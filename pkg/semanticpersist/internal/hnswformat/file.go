package hnswformat

import "github.com/dariasmyr/fts-engine/v2/internal/format"

// FileMetadata describes one encoded segment file.
type FileMetadata struct {
	format.FileRef
	CRC32 uint32
}
