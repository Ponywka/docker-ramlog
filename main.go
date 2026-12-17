package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func main() {
	var (
		sizeStr = flag.String("size", envOr("BUFFER_SIZE", "256m"), "total log buffer size shared by all containers (env BUFFER_SIZE), e.g. 512m, 2g")
		mlock   = flag.String("mlock", envOr("MLOCK", "lazy"), "memory locking against swap (env MLOCK): lazy, full or off")
		socket  = flag.String("socket", envOr("SOCKET", "/run/docker/plugins/ramlog.sock"), "plugin unix socket path (env SOCKET)")
	)
	flag.Parse()

	size, err := parseSize(*sizeStr)
	if err != nil {
		log.Fatalf("invalid size %q: %v", *sizeStr, err)
	}
	mode := MlockMode(*mlock)
	if mode != MlockLazy && mode != MlockFull && mode != MlockOff {
		log.Fatalf("invalid mlock mode %q", *mlock)
	}

	// Keep log contents out of core dumps and away from ptrace by other users.
	syscall.Syscall(syscall.SYS_PRCTL, 4 /* PR_SET_DUMPABLE */, 0, 0)
	syscall.Setrlimit(syscall.RLIMIT_CORE, &syscall.Rlimit{})

	store := newFDStore()
	inherited := inheritedFds()

	var mem *os.File
	if fs := inherited["mem"]; len(fs) > 0 {
		mem = fs[0]
	}
	ring, restored, err := NewRingFile(mem, size, mode)
	if err != nil {
		log.Fatal(err)
	}
	if mem == nil {
		if err := store.Put("mem", ring.File()); err != nil {
			log.Printf("fd store: %v (buffer will not survive a restart)", err)
		}
	} else if !restored {
		log.Printf("stored buffer does not match the configured size, starting empty")
	}
	log.Printf("ring buffer %d MiB, mlock=%s, restored=%v (%d MiB of logs)", ring.size>>20, mode, restored, ring.Used()>>20)

	var ln net.Listener
	if fs := inherited["sock"]; len(fs) > 0 {
		if ln, err = net.FileListener(fs[0]); err != nil {
			log.Fatal(err)
		}
	} else {
		os.Remove(*socket)
		if ln, err = net.Listen("unix", *socket); err != nil {
			log.Fatal(err)
		}
		os.Chmod(*socket, 0600)
	}

	driver := NewDriver(ring, store)
	for name, files := range inherited {
		if strings.HasPrefix(name, fifoPrefix) {
			for _, f := range files {
				driver.Adopt(name, f)
			}
		}
	}
	store.Ready()

	go func() {
		for range time.Tick(time.Minute) {
			ring.GC()
		}
	}()
	go func() {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
		<-sig
		os.Exit(0)
	}()

	log.Fatal(http.Serve(ln, driver.Handler()))
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func parseSize(s string) (uint64, error) {
	s = strings.ToLower(strings.TrimSpace(s))
	s = strings.TrimSuffix(strings.TrimSuffix(s, "b"), "i")
	mult := uint64(1)
	if n := len(s); n > 0 {
		switch s[n-1] {
		case 'k':
			mult = 1 << 10
		case 'm':
			mult = 1 << 20
		case 'g':
			mult = 1 << 30
		case 't':
			mult = 1 << 40
		}
		if mult > 1 {
			s = s[:n-1]
		}
	}
	v, err := strconv.ParseUint(strings.TrimSpace(s), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("expected a number with optional k/m/g suffix")
	}
	return v * mult, nil
}
