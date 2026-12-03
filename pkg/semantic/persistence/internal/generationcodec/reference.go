package generationcodec

import (
	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/internal/binio/record"
)

// FileRef identifies an immutable persisted file by size and SHA-256.
type FileRef = binio.FileRef

func encodeFileRef(e *record.Output, value FileRef) {
	e.WriteUint64(value.Size)
	e.WriteBytes(value.SHA256[:])
}

func decodeFileRef(d *record.Input) FileRef {
	value := FileRef{Size: d.ReadUint64()}
	d.ReadInto(value.SHA256[:])
	return value
}
