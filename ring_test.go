package main

import (
	"fmt"
	"net"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"
)

func newTestRing(t *testing.T) *Ring {
	t.Helper()
	r, err := NewRing(minSize, MlockOff)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func lines(t *testing.T, r *Ring, c *Container, q Query) []string {
	t.Helper()
	pos, _, _, _ := r.Collect(c, 0, q)
	out, _ := r.Encode(nil, pos, 1<<30)
	var res []string
	for len(out) > 0 {
		n := int(out[0])<<24 | int(out[1])<<16 | int(out[2])<<8 | int(out[3])
		var e Entry
		if err := decodeEntry(out[4:4+n], &e); err != nil {
			t.Fatal(err)
		}
		res = append(res, strings.TrimSuffix(string(e.Line), "\n"))
		out = out[4+n:]
	}
	return res
}

func TestEvictionAcrossContainers(t *testing.T) {
	r := newTestRing(t)
	a, b := r.Container("a"), r.Container("b")
	payload := []byte(strings.Repeat("x", 1000))
	total := 3 * int(r.size) / 1000
	for i := 0; i < total; i++ {
		c := a
		if i%3 == 0 {
			c = b
		}
		r.Append(c, &Entry{Time: int64(i + 1), Line: append([]byte(fmt.Sprintf("%08d", i)), payload...)})
	}
	if r.Used() > r.size {
		t.Fatalf("used %d > size %d", r.Used(), r.size)
	}
	got := lines(t, r, a, Query{Tail: -1})
	if len(got) == 0 || len(got) >= total {
		t.Fatalf("unexpected line count %d", len(got))
	}
	prev := -1
	for _, l := range got {
		var n int
		fmt.Sscanf(l[:8], "%d", &n)
		if n%3 == 0 || n <= prev {
			t.Fatalf("foreign or unordered line %d after %d", n, prev)
		}
		prev = n
	}
	if last := got[len(got)-1][:8]; last != fmt.Sprintf("%08d", total-1) && last != fmt.Sprintf("%08d", total-2) {
		t.Fatalf("newest line missing: %s", last)
	}
}

func TestTailSinceUntil(t *testing.T) {
	r := newTestRing(t)
	c := r.Container("c")
	for i := 1; i <= 10; i++ {
		r.Append(c, &Entry{Time: int64(i), Line: []byte(fmt.Sprint(i))})
	}
	if got := fmt.Sprint(lines(t, r, c, Query{Tail: 3})); got != "[8 9 10]" {
		t.Fatal(got)
	}
	if got := lines(t, r, c, Query{Tail: 0}); len(got) != 0 {
		t.Fatal(got)
	}
	if got := fmt.Sprint(lines(t, r, c, Query{Tail: -1, Since: 4, Until: 6})); got != "[4 5 6]" {
		t.Fatal(got)
	}
}

func TestPartialStaysTogether(t *testing.T) {
	r := newTestRing(t)
	c := r.Container("c")
	r.Append(c, &Entry{Time: 1, Line: []byte("old")})
	r.Append(c, &Entry{Time: 2, Line: []byte("p1"), Partial: true, ID: []byte("id"), Ordinal: 1})
	r.Append(c, &Entry{Time: 3, Line: []byte("p2"), Partial: true, Last: true, ID: []byte("id"), Ordinal: 2})
	if got := fmt.Sprint(lines(t, r, c, Query{Tail: 1})); got != "[p1 p2]" {
		t.Fatal(got)
	}
}

func TestFollowWakesAndStops(t *testing.T) {
	r := newTestRing(t)
	c := r.Container("c")
	r.SetActive(c, 1)
	defer r.Follow(c)()
	_, cursor, wait, _ := r.Collect(c, 0, Query{Tail: -1})
	r.Append(c, &Entry{Time: 1, Line: []byte("new")})
	select {
	case <-wait:
	case <-time.After(time.Second):
		t.Fatal("not woken")
	}
	pos, _, _, active := r.Collect(c, cursor, Query{Tail: -1})
	if len(pos) != 1 || !active {
		t.Fatalf("pos=%v active=%v", pos, active)
	}
	pos, _, _, _ = r.Collect(c, cursor+1<<40, Query{Tail: -1})
	if len(pos) != 0 {
		t.Fatal("cursor ignored")
	}
}

func TestGC(t *testing.T) {
	r := newTestRing(t)
	old := r.Container("old")
	r.Append(old, &Entry{Time: 1, Line: []byte("x")})
	big := r.Container("big")
	for i := 0; i < 2*int(r.size)/maxLine+2; i++ {
		r.Append(big, &Entry{Time: 2, Line: make([]byte, maxLine)})
	}
	r.GC()
	if _, ok := r.containers["old"]; ok {
		t.Fatal("evicted container kept")
	}
	if _, ok := r.containers["big"]; !ok {
		t.Fatal("live container dropped")
	}
}

func TestProtoRoundTrip(t *testing.T) {
	in := Entry{Stderr: true, Time: 123456789, Line: []byte("hello"), Partial: true, Last: true, ID: []byte("uuid"), Ordinal: 7}
	frame := appendFrame(nil, &in, false)
	var out Entry
	if err := decodeEntry(frame[4:], &out); err != nil {
		t.Fatal(err)
	}
	if string(out.Line) != "hello" || !out.Stderr || out.Time != in.Time || !out.Partial || !out.Last || string(out.ID) != "uuid" || out.Ordinal != 7 {
		t.Fatalf("%+v", out)
	}
}

func TestParseSize(t *testing.T) {
	for in, want := range map[string]uint64{"512m": 512 << 20, "1G": 1 << 30, "64MiB": 64 << 20, "8192": 8192, "4kb": 4096} {
		if got, err := parseSize(in); err != nil || got != want {
			t.Errorf("%s: %d %v", in, got, err)
		}
	}
	if _, err := parseSize("abc"); err == nil {
		t.Error("expected error")
	}
}

func TestSurvivesRestart(t *testing.T) {
	r1 := newTestRing(t)
	a, b := r1.Container("a"), r1.Container("b")
	for i := 1; i <= 5; i++ {
		r1.Append(a, &Entry{Time: int64(i), Line: []byte(fmt.Sprint("a", i))})
		r1.Append(b, &Entry{Time: int64(i), Line: []byte(fmt.Sprint("b", i))})
	}
	f := r1.File()
	syscall.Munmap(r1.mem) // the old process is gone; only the stored fd remains

	r2, restored, err := NewRingFile(f, minSize, MlockOff)
	if err != nil || !restored {
		t.Fatalf("restored=%v err=%v", restored, err)
	}
	if got := fmt.Sprint(lines(t, r2, r2.Container("a"), Query{Tail: -1})); got != "[a1 a2 a3 a4 a5]" {
		t.Fatal(got)
	}
	r2.Append(r2.Container("b"), &Entry{Time: 6, Line: []byte("b6")})
	if got := fmt.Sprint(lines(t, r2, r2.Container("b"), Query{Tail: 2})); got != "[b5 b6]" {
		t.Fatal(got)
	}
}

func TestResizeStartsEmpty(t *testing.T) {
	r1 := newTestRing(t)
	r1.Append(r1.Container("a"), &Entry{Time: 1, Line: []byte("x")})
	r2, restored, err := NewRingFile(r1.File(), 2*minSize, MlockOff)
	if err != nil || restored {
		t.Fatalf("restored=%v err=%v", restored, err)
	}
	if got := lines(t, r2, r2.Container("a"), Query{Tail: -1}); len(got) != 0 {
		t.Fatal(got)
	}
}

func TestFDStoreMessage(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/notify"
	srv, err := net.ListenUnixgram("unixgram", &net.UnixAddr{Name: path, Net: "unixgram"})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	t.Setenv("NOTIFY_SOCKET", path)
	s := newFDStore()
	f, _ := os.Open("/dev/null")
	defer f.Close()
	if err := s.Put("mem", f); err != nil {
		t.Fatal(err)
	}
	buf, oob := make([]byte, 256), make([]byte, 256)
	n, oobn, _, _, err := srv.ReadMsgUnix(buf, oob)
	if err != nil || string(buf[:n]) != "FDSTORE=1\nFDNAME=mem" {
		t.Fatalf("%q %v", buf[:n], err)
	}
	msgs, _ := syscall.ParseSocketControlMessage(oob[:oobn])
	if len(msgs) != 1 {
		t.Fatal("no fd passed")
	}
	var nilStore *fdStore
	if nilStore.Put("x", f) != nil || nilStore.Ready() != nil {
		t.Fatal("nil store must be a no-op")
	}
}
