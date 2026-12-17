package main

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const (
	pluginContentType = "application/vnd.docker.plugins.v1.2+json"
	maxFrame          = 4 << 20
	batchBytes        = 256 << 10
)

const fifoPrefix = "f."

type Driver struct {
	ring  *Ring
	store *fdStore

	mu    sync.Mutex
	files map[string]*os.File // by fifo name chosen by the daemon
}

func NewDriver(r *Ring, s *fdStore) *Driver {
	return &Driver{ring: r, store: s, files: map[string]*os.File{}}
}

// Adopt resumes reading a fifo that systemd handed back after a restart.
// Its fd store name is "f.<container id>.<fifo name>".
func (d *Driver) Adopt(name string, f *os.File) {
	cid, key, ok := strings.Cut(strings.TrimPrefix(name, fifoPrefix), ".")
	if !ok || !strings.HasPrefix(name, fifoPrefix) {
		f.Close()
		return
	}
	d.track(d.ring.Container(cid), f, key)
}

func (d *Driver) track(c *Container, f *os.File, key string) {
	d.mu.Lock()
	if old := d.files[key]; old != nil {
		old.Close()
	}
	d.files[key] = f
	d.mu.Unlock()
	d.ring.SetActive(c, 1)
	go func() {
		d.feed(c, f)
		f.Close()
		d.store.Remove(fifoPrefix + c.id + "." + key)
		d.mu.Lock()
		if d.files[key] == f {
			delete(d.files, key)
		}
		d.mu.Unlock()
		d.ring.SetActive(c, -1)
	}()
}

func (d *Driver) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/Plugin.Activate", func(w http.ResponseWriter, _ *http.Request) {
		reply(w, map[string]any{"Implements": []string{"LogDriver"}})
	})
	mux.HandleFunc("/LogDriver.Capabilities", func(w http.ResponseWriter, _ *http.Request) {
		reply(w, map[string]any{"Cap": map[string]bool{"ReadLogs": true}})
	})
	mux.HandleFunc("/LogDriver.StartLogging", d.startLogging)
	mux.HandleFunc("/LogDriver.StopLogging", d.stopLogging)
	mux.HandleFunc("/LogDriver.ReadLogs", d.readLogs)
	return mux
}

func reply(w http.ResponseWriter, v map[string]any) {
	w.Header().Set("Content-Type", pluginContentType)
	json.NewEncoder(w).Encode(v)
}

func replyErr(w http.ResponseWriter, err error) {
	reply(w, map[string]any{"Err": err.Error()})
}

type info struct {
	ContainerID string
}

func (d *Driver) startLogging(w http.ResponseWriter, req *http.Request) {
	var body struct {
		File string
		Info info
	}
	if err := json.NewDecoder(req.Body).Decode(&body); err != nil || body.File == "" || body.Info.ContainerID == "" {
		replyErr(w, errors.New("invalid StartLogging request"))
		return
	}
	// The daemon holds the write end open, so this does not block.
	f, err := os.OpenFile(body.File, os.O_RDONLY, 0)
	if err != nil {
		replyErr(w, err)
		return
	}
	key := filepath.Base(body.File)
	d.ring.GC()
	c := d.ring.Container(body.Info.ContainerID)
	if err := d.store.Put(fifoPrefix+c.id+"."+key, f); err != nil {
		log.Printf("fd store: %v (logging continues, but will not survive a restart)", err)
	}
	d.track(c, f, key)
	reply(w, map[string]any{})
}

// stopLogging lets the feeder drain what the daemon already wrote, with a hard stop as a safety net.
func (d *Driver) stopLogging(w http.ResponseWriter, req *http.Request) {
	var body struct{ File string }
	json.NewDecoder(req.Body).Decode(&body)
	d.mu.Lock()
	f := d.files[filepath.Base(body.File)]
	d.mu.Unlock()
	if f != nil {
		time.AfterFunc(2*time.Second, func() { f.Close() })
	}
	reply(w, map[string]any{})
}

func (d *Driver) feed(c *Container, f *os.File) {
	br := bufio.NewReaderSize(f, 64<<10)
	var hdr [4]byte
	var buf []byte
	var e Entry
	for {
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			return
		}
		n := binary.BigEndian.Uint32(hdr[:])
		if n > maxFrame {
			log.Printf("container %.12s: oversized frame (%d bytes), stopping", c.id, n)
			return
		}
		if cap(buf) < int(n) {
			buf = make([]byte, n)
		}
		buf = buf[:n]
		if _, err := io.ReadFull(br, buf); err != nil {
			return
		}
		if err := decodeEntry(buf, &e); err != nil {
			log.Printf("container %.12s: %v", c.id, err)
			continue
		}
		d.ring.Append(c, &e)
	}
}

func (d *Driver) readLogs(w http.ResponseWriter, req *http.Request) {
	var body struct {
		Info   info
		Config struct {
			Since, Until time.Time
			Tail         int
			Follow       bool
		}
	}
	if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	q := Query{Tail: body.Config.Tail}
	if !body.Config.Since.IsZero() {
		q.Since = body.Config.Since.UnixNano()
	}
	if !body.Config.Until.IsZero() {
		q.Until = body.Config.Until.UnixNano()
	}

	ring := d.ring
	c := ring.Container(body.Info.ContainerID)
	if body.Config.Follow {
		defer ring.Follow(c)()
	}

	w.Header().Set("Content-Type", "application/x-json-stream")
	w.WriteHeader(http.StatusOK)
	rc := http.NewResponseController(w)
	rc.Flush()

	var out []byte
	var minPos uint64
	for {
		pos, cursor, wait, active := ring.Collect(c, minPos, q)
		for len(pos) > 0 {
			var n int
			out, n = ring.Encode(out[:0], pos, batchBytes)
			pos = pos[n:]
			if len(out) > 0 {
				if _, err := w.Write(out); err != nil {
					return
				}
				rc.Flush()
			}
		}
		minPos = cursor
		q.Tail, q.Since = -1, 0
		if !body.Config.Follow || !active {
			return
		}
		select {
		case <-wait:
		case <-req.Context().Done():
			return
		}
	}
}
