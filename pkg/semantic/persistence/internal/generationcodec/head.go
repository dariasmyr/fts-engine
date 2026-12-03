package generationcodec

import (
	"bytes"
	"crypto/sha256"

	"github.com/dariasmyr/fts-engine/v2/internal/binio/record"
)

const headVersion = uint16(1)

const headEncodedSize = record.HeaderSize + record.Uint64Size + sha256.Size + record.ChecksumSize

// Head is the decoded SCUR payload stored in CURRENT.
type Head struct {
	GenerationID uint64
	ManifestHash [sha256.Size]byte
}

func EncodeHead(value Head, limits record.Limits) ([]byte, error) {
	if err := limits.ValidateFile(); err != nil {
		return nil, err
	}
	if value.GenerationID == 0 {
		return nil, record.ErrCorrupt
	}

	var data bytes.Buffer
	e := record.NewOutput(&data, "SCUR", headVersion, headEncodedSize, limits)
	e.WriteUint64(value.GenerationID)
	e.WriteBytes(value.ManifestHash[:])
	if _, err := e.Finish(); err != nil {
		return nil, err
	}
	return data.Bytes(), nil
}

func DecodeHead(data []byte, limits record.Limits) (Head, error) {
	if err := limits.ValidateFile(); err != nil {
		return Head{}, err
	}

	d, err := record.NewInput(data, "SCUR", headVersion, limits)
	if err != nil {
		return Head{}, err
	}

	value := Head{GenerationID: d.ReadUint64()}
	d.ReadInto(value.ManifestHash[:])
	if err := d.Done(); err != nil {
		return Head{}, err
	}
	if value.GenerationID == 0 {
		return Head{}, record.ErrCorrupt
	}
	return value, nil
}
