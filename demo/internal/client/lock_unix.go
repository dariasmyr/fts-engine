//go:build darwin || linux || freebsd || openbsd || netbsd || dragonfly

package client

import (
	"fmt"
	"os"
	"syscall"
)

// Serialize writers for the display directory. Closing the descriptor or
// terminating the process releases the lock, including after a crash.
func lockPreparation(dir string) (func(), error) {
	f, err := os.Open(dir)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, fmt.Errorf("lock preparation directory: %w", err)
	}
	return func() { f.Close() }, nil
}
