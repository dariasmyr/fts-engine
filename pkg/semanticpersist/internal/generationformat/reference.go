package generationformat

import (
	"crypto/sha256"

	"github.com/dariasmyr/fts-engine/v2/internal/format"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/recordcodec"
)

// FileRef identifies an immutable persisted file by size and SHA-256.
type FileRef = format.FileRef

func encodeFileRef(e *recordcodec.Encoder, value FileRef) {
	e.WriteUint64(value.Size)
	e.WriteBytes(value.SHA256[:])
}

func decodeFileRef(d *recordcodec.Decoder) FileRef {
	value := FileRef{Size: d.ReadUint64()}
	copy(value.SHA256[:], d.ReadBytes(sha256.Size))
	return value
}
