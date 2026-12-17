//go:build !(amd64 || arm64)

package main

import "os"

// createShm falls back to an unlinked tmpfs file where memfd_create is not wired up.
func createShm() (*os.File, error) {
	f, err := os.CreateTemp("/dev/shm", "ramlog-")
	if err != nil {
		return nil, err
	}
	os.Remove(f.Name())
	return f, nil
}
