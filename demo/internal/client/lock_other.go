//go:build !darwin && !linux && !freebsd && !openbsd && !netbsd && !dragonfly

package client

import (
	"fmt"
	"os"
	"path/filepath"
)

func lockPreparation(dir string) (func(), error) {
	path := filepath.Join(dir, ".prepare.lock")
	if err := os.Mkdir(path, 0700); err != nil {
		return nil, fmt.Errorf("lock preparation directory (remove %s only if no prepare is active): %w", path, err)
	}
	return func() { os.Remove(path) }, nil
}
