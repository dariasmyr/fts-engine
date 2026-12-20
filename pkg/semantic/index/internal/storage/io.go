package storage

import (
	"context"
	"crypto/sha256"
	"io"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/internal/fsio"
)

// ReadManifest returns the bytes and identity of the same bounded read.
func (l Layout) ReadManifest(ctx context.Context, id, maxBytes uint64) ([]byte, binio.FileRef, error) {
	if err := ctx.Err(); err != nil {
		return nil, binio.FileRef{}, err
	}
	if err := fsio.ValidateDirectory(l.Generation(id)); err != nil {
		return nil, binio.FileRef{}, err
	}
	data, err := fsio.ReadRegularFile(l.Manifest(id), maxBytes)
	if err != nil {
		return nil, binio.FileRef{}, err
	}
	return data, binio.FileRef{Size: uint64(len(data)), SHA256: sha256.Sum256(data)}, nil
}

// WriteFile exposes the codec's identity only after sync and close succeed.
// The caller owns cleanup of the surrounding temporary directory.
func WriteFile(path string, encode func(io.Writer) (binio.FileRef, error)) (binio.FileRef, error) {
	var ref binio.FileRef
	err := fsio.WriteExclusiveFile(path, 0o600, func(writer io.Writer) error {
		var err error
		ref, err = encode(writer)
		return err
	})
	if err != nil {
		return binio.FileRef{}, err
	}
	return ref, nil
}
