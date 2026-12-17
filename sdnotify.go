package main

import (
	"os"
	"strconv"
	"strings"
	"syscall"
)

// fdStore talks to systemd's notify socket to park file descriptors in the
// service manager, which keeps them across restarts of this process.
// A nil *fdStore (not run by systemd) turns every call into a no-op.
type fdStore struct{ addr string }

func newFDStore() *fdStore {
	a := os.Getenv("NOTIFY_SOCKET")
	if a == "" {
		return nil
	}
	return &fdStore{addr: a}
}

func (s *fdStore) send(msg string, fds ...int) error {
	fd, err := syscall.Socket(syscall.AF_UNIX, syscall.SOCK_DGRAM|syscall.SOCK_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer syscall.Close(fd)
	var oob []byte
	if len(fds) > 0 {
		oob = syscall.UnixRights(fds...)
	}
	// A leading '@' selects an abstract socket, which SockaddrUnix understands.
	return syscall.Sendmsg(fd, []byte(msg), oob, &syscall.SockaddrUnix{Name: s.addr}, 0)
}

func (s *fdStore) Ready() error {
	if s == nil {
		return nil
	}
	return s.send("READY=1")
}

// Put stores (a duplicate of) f under name, replacing an earlier entry of that name.
func (s *fdStore) Put(name string, f *os.File) error {
	if s == nil {
		return nil
	}
	rc, err := f.SyscallConn()
	if err != nil {
		return err
	}
	var serr error
	err = rc.Control(func(fd uintptr) {
		serr = s.send("FDSTORE=1\nFDNAME="+name, int(fd))
	})
	if err != nil {
		return err
	}
	return serr
}

func (s *fdStore) Remove(name string) {
	if s != nil {
		s.send("FDSTOREREMOVE=1\nFDNAME=" + name)
	}
}

// inheritedFds returns the descriptors systemd passed in (sockets and the fd store), by name.
func inheritedFds() map[string][]*os.File {
	out := map[string][]*os.File{}
	pid, _ := strconv.Atoi(os.Getenv("LISTEN_PID"))
	n, _ := strconv.Atoi(os.Getenv("LISTEN_FDS"))
	names := strings.Split(os.Getenv("LISTEN_FDNAMES"), ":")
	os.Unsetenv("LISTEN_PID")
	os.Unsetenv("LISTEN_FDS")
	os.Unsetenv("LISTEN_FDNAMES")
	if pid != os.Getpid() {
		return out
	}
	for i := 0; i < n; i++ {
		fd := 3 + i
		syscall.CloseOnExec(fd)
		name := "unknown"
		if i < len(names) {
			name = names[i]
		}
		out[name] = append(out[name], os.NewFile(uintptr(fd), name))
	}
	return out
}
