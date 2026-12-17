//go:build amd64 || arm64

package main

import (
	"os"
	"syscall"
	"unsafe"
)

func createShm() (*os.File, error) {
	name, _ := syscall.BytePtrFromString("ramlog")
	const mfdCloexec = 1
	fd, _, errno := syscall.Syscall(sysMemfdCreate, uintptr(unsafe.Pointer(name)), mfdCloexec, 0)
	if errno != 0 {
		return nil, errno
	}
	return os.NewFile(fd, "ramlog-memfd"), nil
}
