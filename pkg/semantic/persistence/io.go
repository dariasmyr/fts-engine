package persistence

import (
	"context"
	"errors"
	"io"
	"os"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/internal/fsio"
)

// readFile owns the exact file; decode owns EOF and integrity checks. The extra
// byte remains visible to distinguish exact length from a trailing byte.
func readFile[T any](path string, ref binio.FileRef, limit uint64, decode func(io.Reader) (T, error)) (T, error) {
	return readReferencedFile(path, ref, limit, func(file *os.File) (T, error) {
		return decode(sizeLimitedReader(file, ref.Size))
	})
}

func sizeLimitedReader(file *os.File, expectedSize uint64) io.Reader {
	// Let the decoder detect a trailing byte instead of seeing a synthetic EOF.
	return io.LimitReader(file, int64(expectedSize)+1)
}

// readReferencedFile opens the file for read and closes it when read returns.
func readReferencedFile[T any](path string, ref binio.FileRef, limit uint64, read func(*os.File) (T, error)) (T, error) {
	file, err := fsio.OpenReferencedFile(path, ref, limit)
	if err != nil {
		var zero T
		return zero, corruptMissingReference(mapPersistFSError(err))
	}
	// Retain the read-only close policy: a close error does not replace the
	// result of reading. verifyReferencedFile reports close errors (and sync
	// errors if requested).
	defer file.Close()
	return read(file)
}

func verifyReferencedFile(ctx context.Context, path string, ref binio.FileRef, limit uint64, mode segmentVerification) error {
	err := fsio.VerifyFile(ctx, path, ref, limit, mode == verifyAndSync)
	return corruptMissingReference(mapPersistFSError(err))
}

func corruptMissingReference(err error) error {
	if errors.Is(err, os.ErrNotExist) {
		return ErrCorrupt
	}
	return err
}

// writeFile exposes the codec's identity only after sync and close succeed.
// The caller owns cleanup of the surrounding temporary directory.
func writeFile(path string, encode func(io.Writer) (binio.FileRef, error)) (binio.FileRef, error) {
	var ref binio.FileRef
	err := fsio.WriteExclusiveFile(path, 0o600, func(writer io.Writer) error {
		var err error
		ref, err = encode(writer)
		return err
	})
	if err != nil {
		return binio.FileRef{}, mapFormatError(err)
	}
	return ref, nil
}
