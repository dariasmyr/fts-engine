package index

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/internal/fsio"
)

// Opening a required object and decoding its contents have different error
// contracts. In particular, a missing object means a broken manifest reference.
func readReferencedFile[T any](path string, ref binio.FileRef, limit uint64, decode func(io.Reader) (T, error)) (T, error) {
	file, err := fsio.OpenReferencedFile(path, ref, limit)
	if err != nil {
		var zero T
		return zero, fmt.Errorf("open %s: %w", filepath.Base(path), corruptMissingReference(err))
	}
	defer file.Close()

	// Allow one extra byte so the decoder detects growth after the size check.
	value, err := decode(io.LimitReader(file, int64(ref.Size)+1))
	if err != nil {
		return value, fmt.Errorf("%s: %w", filepath.Base(path), err)
	}
	return value, nil
}

func verifyReferencedFile(ctx context.Context, path string, ref binio.FileRef, limit uint64, mode segmentVerification) error {
	if err := fsio.VerifyFile(ctx, path, ref, limit, mode == verifyAndSync); err != nil {
		return fmt.Errorf("verify %s: %w", filepath.Base(path), corruptMissingReference(err))
	}
	return nil
}

func corruptMissingReference(err error) error {
	if errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("%w: %v", ErrCorrupt, err)
	}
	return err
}
