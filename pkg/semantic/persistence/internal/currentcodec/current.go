// Package currentcodec encodes and decodes CURRENT (SCUR), the pointer to the
// published generation and its manifest digest. It does not open files.
package currentcodec

import (
	"bytes"
	"crypto/sha256"

	"github.com/dariasmyr/fts-engine/v2/internal/binio/record"
)

const currentVersion = uint16(1)

const currentEncodedSize = record.HeaderSize + record.Uint64Size + sha256.Size + record.ChecksumSize

// Current is the decoded SCUR payload stored in CURRENT.
type Current struct {
	GenerationID uint64
	ManifestHash [sha256.Size]byte
}

func Encode(value Current, limits record.Limits) ([]byte, error) {
	if err := limits.ValidateFile(); err != nil {
		return nil, err
	}
	if value.GenerationID == 0 {
		return nil, record.ErrCorrupt
	}

	var data bytes.Buffer
	e := record.NewOutput(&data, "SCUR", currentVersion, currentEncodedSize, limits)
	e.WriteUint64(value.GenerationID)
	e.WriteBytes(value.ManifestHash[:])
	if _, err := e.Finish(); err != nil {
		return nil, err
	}
	return data.Bytes(), nil
}

func Decode(data []byte, limits record.Limits) (Current, error) {
	if err := limits.ValidateFile(); err != nil {
		return Current{}, err
	}

	d, err := record.NewInput(data, "SCUR", currentVersion, limits)
	if err != nil {
		return Current{}, err
	}

	value := Current{GenerationID: d.ReadUint64()}
	d.ReadInto(value.ManifestHash[:])
	if err := d.Done(); err != nil {
		return Current{}, err
	}
	if value.GenerationID == 0 {
		return Current{}, record.ErrCorrupt
	}
	return value, nil
}
