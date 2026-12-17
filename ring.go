package main

import (
	"encoding/binary"
	"fmt"
	"log"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"unsafe"
)

const (
	noPrev    = ^uint64(0)
	hdrSize   = 26
	maxLine   = 1 << 20
	maxIDLen  = 64
	minSize   = 8 << 20
	lockChunk = 4 << 20

	shmMagic      = 0x52414d4c4f470003
	maxContainers = 8192
	shmHeaderSize = 4096
	shmTableSize  = maxContainers * 80
	ringOff       = shmHeaderSize + shmTableSize
)

type MlockMode string

const (
	MlockLazy MlockMode = "lazy" // lock pages as the buffer fills, warn on failure
	MlockFull MlockMode = "full" // lock everything at startup, fail if impossible
	MlockOff  MlockMode = "off"
)

// Shared memory layout (a memfd, so it can outlive the process when held by systemd):
//
//	[shmHeader page][container slot table][ring buffer]
//
// Everything needed to resume lives there. A record is published by advancing head
// and only then linking it from its container slot, so a crash at any point leaves
// a consistent state (at worst the last record is not reachable from its container).
type shmHeader struct {
	magic, ringSize uint64
	head, tail      uint64 // logical positions; physical offset is pos % ringSize
}

type slot struct {
	last  uint64 // position of the container's newest record, or noPrev
	used  uint32
	idLen uint32
	id    [64]byte
}

// Record layout at a logical position (little endian):
//
//	0  u32 total length (header + id + line)
//	4  u64 position of the previous record of the same container, or noPrev
//	12 i64 time (unix nanoseconds)
//	20 u8  flags: 1 stderr, 2 partial, 4 last
//	21 i32 partial ordinal
//	25 u8  id length
//	26 id, line
//
// Positions only grow, so a record is alive iff pos >= tail and stale
// back-pointers are detected without any cleanup.
type Ring struct {
	mu         sync.RWMutex
	file       *os.File
	mem        []byte
	hdr        *shmHeader
	slots      []slot
	buf        []byte
	size       uint64
	lockedTo   uint64
	containers map[string]*Container
}

type Container struct {
	id         string
	slot       *slot
	persistent bool
	active     int
	followers  int
	notify     chan struct{}
}

func NewRing(size uint64, mode MlockMode) (*Ring, error) {
	r, _, err := NewRingFile(nil, size, mode)
	return r, err
}

// NewRingFile maps the shared memory in f, or in a fresh memfd when f is nil.
// restored reports that existing contents were kept.
func NewRingFile(f *os.File, size uint64, mode MlockMode) (r *Ring, restored bool, err error) {
	if size < minSize {
		return nil, false, fmt.Errorf("buffer size must be at least %d bytes", minSize)
	}
	size = (size + 4095) &^ 4095
	total := int64(ringOff + size)
	if f == nil {
		if f, err = createShm(); err != nil {
			return nil, false, fmt.Errorf("memfd: %w", err)
		}
	}
	resized := false
	if st, err := f.Stat(); err != nil || st.Size() != total {
		if err := f.Truncate(total); err != nil {
			return nil, false, fmt.Errorf("resize: %w", err)
		}
		resized = true
	}
	mem, err := syscall.Mmap(int(f.Fd()), 0, int(total), syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	if err != nil {
		return nil, false, fmt.Errorf("mmap: %w", err)
	}
	const madvDontDump = 16
	_ = syscall.Madvise(mem, madvDontDump)

	r = &Ring{
		file: f, mem: mem, size: size, buf: mem[ringOff:],
		hdr:        (*shmHeader)(unsafe.Pointer(&mem[0])),
		slots:      unsafe.Slice((*slot)(unsafe.Pointer(&mem[shmHeaderSize])), maxContainers),
		containers: map[string]*Container{},
	}
	h := r.hdr
	restored = !resized && h.magic == shmMagic && h.ringSize == size && h.tail <= h.head && h.head-h.tail <= size
	if !restored {
		clear(mem[:ringOff])
		h.magic, h.ringSize = shmMagic, size
	}

	switch mode {
	case MlockOff:
		r.lockedTo = size
	case MlockFull:
		if err := syscall.Mlock(mem); err != nil {
			syscall.Munmap(mem)
			return nil, false, fmt.Errorf("mlock %d bytes (needs CAP_IPC_LOCK or a higher RLIMIT_MEMLOCK): %w", len(mem), err)
		}
		r.lockedTo = size
	default:
		if err := syscall.Mlock(mem[:ringOff]); err != nil {
			log.Printf("WARNING: mlock failed, log memory may be swapped out: %v", err)
			r.lockedTo = size
		} else {
			r.ensureLocked(min(h.head, size))
		}
	}

	for i := range r.slots {
		s := &r.slots[i]
		if s.used != 0 {
			id := string(s.id[:s.idLen])
			r.containers[id] = &Container{id: id, slot: s, persistent: true, notify: make(chan struct{})}
		}
	}
	return r, restored, nil
}

// File is the shared memory; keep it alive elsewhere (the fd store) to survive a restart.
func (r *Ring) File() *os.File { return r.file }

func (r *Ring) Close() {
	syscall.Munmap(r.mem)
	r.file.Close()
}

func (r *Ring) put(pos uint64, p []byte) {
	i := pos % r.size
	n := copy(r.buf[i:r.size], p)
	if n < len(p) {
		copy(r.buf, p[n:])
	}
}

func (r *Ring) get(pos uint64, p []byte) {
	i := pos % r.size
	n := copy(p, r.buf[i:r.size])
	if n < len(p) {
		copy(p[n:], r.buf)
	}
}

// view returns n bytes at pos, zero-copy unless the range wraps around the buffer end.
func (r *Ring) view(pos uint64, n int, scratch *[]byte) []byte {
	i := pos % r.size
	if i+uint64(n) <= r.size {
		return r.buf[i : i+uint64(n)]
	}
	if cap(*scratch) < n {
		*scratch = make([]byte, n)
	}
	s := (*scratch)[:n]
	r.get(pos, s)
	return s
}

func (r *Ring) ensureLocked(upTo uint64) {
	if upTo > r.size {
		upTo = r.size
	}
	for r.lockedTo < upTo {
		end := min(r.lockedTo+lockChunk, r.size)
		if err := syscall.Mlock(r.buf[r.lockedTo:end]); err != nil {
			log.Printf("WARNING: mlock failed, log memory may be swapped out: %v", err)
			r.lockedTo = r.size
			return
		}
		r.lockedTo = end
	}
}

func (r *Ring) Container(id string) *Container {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.containerLocked(id)
}

func (r *Ring) containerLocked(id string) *Container {
	c := r.containers[id]
	if c != nil {
		return c
	}
	c = &Container{id: id, notify: make(chan struct{})}
	if len(id) <= 64 {
		for i := range r.slots {
			if s := &r.slots[i]; s.used == 0 {
				s.last, s.idLen = noPrev, uint32(len(id))
				copy(s.id[:], id)
				atomic.StoreUint32(&s.used, 1)
				c.slot, c.persistent = s, true
				break
			}
		}
	}
	if c.slot == nil { // table full: still works, just not restorable
		c.slot = &slot{last: noPrev}
	}
	r.containers[id] = c
	return c
}

func (c *Container) wakeLocked() {
	if c.followers > 0 {
		close(c.notify)
		c.notify = make(chan struct{})
	}
}

// SetActive marks a log stream of the container as started (+1) or finished (-1).
func (r *Ring) SetActive(c *Container, delta int) {
	r.mu.Lock()
	c.active += delta
	c.wakeLocked()
	r.mu.Unlock()
}

// GC forgets containers that are not logging and whose records are all evicted.
func (r *Ring) GC() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for id, c := range r.containers {
		if last := c.slot.last; c.active == 0 && c.followers == 0 && (last == noPrev || last < r.hdr.tail) {
			if c.persistent {
				atomic.StoreUint32(&c.slot.used, 0)
			}
			delete(r.containers, id)
		}
	}
}

func (r *Ring) Append(c *Container, e *Entry) {
	line, id := e.Line, e.ID
	if len(line) > maxLine {
		line = line[:maxLine]
	}
	if len(id) > maxIDLen {
		id = id[:maxIDLen]
	}
	total := uint64(hdrSize + len(id) + len(line))

	var hdr [hdrSize + maxIDLen]byte
	binary.LittleEndian.PutUint32(hdr[0:], uint32(total))
	binary.LittleEndian.PutUint64(hdr[12:], uint64(e.Time))
	var flags byte
	if e.Stderr {
		flags |= 1
	}
	if e.Partial {
		flags |= 2
	}
	if e.Last {
		flags |= 4
	}
	hdr[20] = flags
	binary.LittleEndian.PutUint32(hdr[21:], uint32(e.Ordinal))
	hdr[25] = byte(len(id))
	copy(hdr[hdrSize:], id)

	r.mu.Lock()
	defer r.mu.Unlock()
	h := r.hdr
	for h.head+total-h.tail > r.size {
		var l [4]byte
		r.get(h.tail, l[:])
		n := uint64(binary.LittleEndian.Uint32(l[:]))
		if n < hdrSize {
			log.Printf("WARNING: corrupted ring buffer, dropping all logs")
			atomic.StoreUint64(&h.tail, h.head)
			break
		}
		atomic.StoreUint64(&h.tail, h.tail+n)
	}
	if r.lockedTo < r.size {
		r.ensureLocked(h.head + total)
	}
	pos := h.head
	binary.LittleEndian.PutUint64(hdr[4:], c.slot.last)
	r.put(pos, hdr[:hdrSize+len(id)])
	r.put(pos+uint64(hdrSize+len(id)), line)
	atomic.StoreUint64(&h.head, pos+total)
	atomic.StoreUint64(&c.slot.last, pos)
	c.wakeLocked()
}

// load decodes the record at pos; the result aliases the buffer or scratch.
func (r *Ring) load(pos uint64, e *Entry, scratch *[]byte) (prev uint64) {
	var h [hdrSize]byte
	r.get(pos, h[:])
	total := int(binary.LittleEndian.Uint32(h[0:]))
	body := r.view(pos+hdrSize, total-hdrSize, scratch)
	idLen := int(h[25])
	*e = Entry{
		Stderr:  h[20]&1 != 0,
		Partial: h[20]&2 != 0,
		Last:    h[20]&4 != 0,
		Time:    int64(binary.LittleEndian.Uint64(h[12:])),
		Ordinal: int32(binary.LittleEndian.Uint32(h[21:])),
		ID:      body[:idLen],
		Line:    body[idLen:],
	}
	return binary.LittleEndian.Uint64(h[4:])
}

type Query struct {
	Since, Until int64 // unix nanoseconds, 0 = unbounded
	Tail         int   // < 0 = all
}

// Collect returns positions (oldest first) of the container's live records at or
// after minPos matching q, plus a cursor to pass as minPos next time, the
// notification channel for the next write and whether the container is still logging.
func (r *Ring) Collect(c *Container, minPos uint64, q Query) (pos []uint64, cursor uint64, wait <-chan struct{}, active bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	head, tail := r.hdr.head, r.hdr.tail
	cursor, wait, active = head, c.notify, c.active > 0
	if q.Tail == 0 {
		return
	}
	var e Entry
	var scratch []byte
	lines := 0
	for p := c.slot.last; p != noPrev && p >= tail && p < head && p >= minPos; {
		prev := r.load(p, &e, &scratch)
		if q.Since != 0 && e.Time < q.Since {
			break
		}
		if q.Until == 0 || e.Time <= q.Until {
			// Fragments of one long line are kept together; count only line ends.
			if !e.Partial || e.Last {
				if q.Tail > 0 && lines == q.Tail {
					break
				}
				lines++
			}
			pos = append(pos, p)
		}
		p = prev
	}
	for i, j := 0, len(pos)-1; i < j; i, j = i+1, j-1 {
		pos[i], pos[j] = pos[j], pos[i]
	}
	return
}

// Encode appends the frames of positions[i:] to dst until dst reaches limit bytes.
func (r *Ring) Encode(dst []byte, positions []uint64, limit int) ([]byte, int) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var e Entry
	var scratch []byte
	i := 0
	for ; i < len(positions) && len(dst) < limit; i++ {
		if positions[i] >= r.hdr.tail {
			r.load(positions[i], &e, &scratch)
			dst = appendFrame(dst, &e, true)
		}
	}
	return dst, i
}

// Follow registers a reader so that writes to c wake it up; call the result to unregister.
func (r *Ring) Follow(c *Container) func() {
	r.mu.Lock()
	c.followers++
	r.mu.Unlock()
	return func() {
		r.mu.Lock()
		c.followers--
		r.mu.Unlock()
	}
}

func (r *Ring) Used() uint64 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.hdr.head - r.hdr.tail
}
