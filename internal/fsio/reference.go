package fsio

import (
	"context"
	"crypto/sha256"
	"io"
	"os"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
)

// OpenReferencedFile requires a non-empty regular file of exactly ref.Size.
// The caller owns the descriptor and must check the data while reading.
func OpenReferencedFile(path string, ref binio.FileRef, limit uint64) (*os.File, error) {
	if ref.Size == 0 {
		return nil, ErrLimitExceeded
	}
	return OpenRegularFile(path, limit, ref.Size)
}

// VerifyFile checks the length and SHA-256 of the referenced file, then syncs
// it if requested. A verification or sync error takes precedence over close.
func VerifyFile(ctx context.Context, path string, ref binio.FileRef, limit uint64, syncFile bool) error {
	file, err := OpenReferencedFile(path, ref, limit)
	if err != nil {
		return err
	}
	hash := sha256.New()
	reader := contextReader{ctx, io.LimitReader(file, int64(ref.Size)+1)}
	n, err := io.CopyBuffer(hash, reader, make([]byte, 64<<10))
	if err == nil {
		var digest [sha256.Size]byte
		hash.Sum(digest[:0])
		switch {
		case uint64(n) != ref.Size:
			err = ErrSizeMismatch
		case digest != ref.SHA256:
			err = ErrDigestMismatch
		case syncFile:
			err = file.Sync()
		}
	}
	closeErr := file.Close()
	if err != nil {
		return err
	}
	return closeErr
}

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}
