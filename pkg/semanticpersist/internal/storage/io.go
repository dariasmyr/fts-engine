package storage

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"os"

	"github.com/dariasmyr/fts-engine/v2/internal/format"
	"github.com/dariasmyr/fts-engine/v2/internal/persistfs"
)

func readRegularFile(path string, limit uint64) ([]byte, error) {
	data, err := persistfs.ReadRegularFile(path, limit)
	return data, mapPersistFSError(err)
}

// readFile owns the exact file; decode owns EOF and integrity checks. The extra
// byte remains visible to distinguish exact length from a trailing byte.
func readFile[T any](path string, ref format.FileRef, limit uint64, decode func(io.Reader) (T, error)) (T, error) {
	file, err := openReferencedFile(path, ref, limit)
	if err != nil {
		var zero T
		return zero, err
	}
	// Retain the read-only close policy: a close error does not replace the
	// result of reading. verifyReferencedFile reports close errors (and sync
	// errors if requested).
	defer file.Close()
	return decode(io.LimitReader(file, int64(ref.Size)+1))
}

func openReferencedFile(path string, ref format.FileRef, limit uint64) (*os.File, error) {
	if ref.Size == 0 {
		return nil, ErrLimitExceeded
	}
	file, err := persistfs.OpenRegularFile(path, limit, ref.Size)
	return file, CorruptMissingReference(mapPersistFSError(err))
}

func verifyReferencedFile(ctx context.Context, path string, ref format.FileRef, limit uint64, mode segmentVerification) error {
	file, err := openReferencedFile(path, ref, limit)
	if err != nil {
		return err
	}
	hash := sha256.New()
	buffer := make([]byte, 64<<10)
	reader := contextReader{ctx: ctx, reader: io.LimitReader(file, int64(ref.Size)+1)}
	written, copyErr := io.CopyBuffer(hash, reader, buffer)
	if copyErr == nil {
		var digest [sha256.Size]byte
		// Sum appends the digest to the provided storage instead of allocating it.
		hash.Sum(digest[:0])
		if uint64(written) != ref.Size || digest != ref.SHA256 {
			copyErr = ErrCorrupt
		}
	}
	if copyErr == nil && mode == verifyAndSync {
		copyErr = file.Sync()
	}
	closeErr := file.Close()
	if copyErr != nil {
		return copyErr
	}
	return closeErr
}

type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r contextReader) Read(data []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(data)
}

func CorruptMissingReference(err error) error {
	if errors.Is(err, os.ErrNotExist) {
		return ErrCorrupt
	}
	return err
}

// writeFile exposes the codec's identity only after sync and close succeed.
// The caller owns cleanup of the surrounding temporary directory.
func writeFile(path string, encode func(io.Writer) (format.FileRef, error)) (format.FileRef, error) {
	var ref format.FileRef
	err := persistfs.WriteExclusiveFile(path, 0o600, func(writer io.Writer) error {
		var err error
		ref, err = encode(writer)
		return err
	})
	if err != nil {
		return format.FileRef{}, MapFormatError(err)
	}
	return ref, nil
}
