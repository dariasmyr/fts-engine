package generationformat

import (
	"bytes"
	"crypto/sha256"

	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/recordcodec"
)

const headVersion = uint16(1)

const headEncodedSize = recordcodec.HeaderSize + recordcodec.Uint64Size + sha256.Size + recordcodec.ChecksumSize

// Head is the decoded SCUR payload stored in CURRENT.
type Head struct {
	GenerationID uint64
	ManifestHash [sha256.Size]byte
}

func EncodeHead(value Head, limits recordcodec.Limits) ([]byte, error) {
	if err := limits.ValidateFile(); err != nil {
		return nil, err
	}
	if value.GenerationID == 0 {
		return nil, recordcodec.ErrCorrupt
	}

	var data bytes.Buffer
	e := recordcodec.NewEncoder(&data, "SCUR", headVersion, headEncodedSize, limits)
	e.WriteUint64(value.GenerationID)
	e.WriteBytes(value.ManifestHash[:])
	if _, err := e.Finish(); err != nil {
		return nil, err
	}
	return data.Bytes(), nil
}

func DecodeHead(data []byte, limits recordcodec.Limits) (Head, error) {
	if err := limits.ValidateFile(); err != nil {
		return Head{}, err
	}

	d, err := recordcodec.NewDecoder(data, "SCUR", headVersion, limits)
	if err != nil {
		return Head{}, err
	}

	value := Head{GenerationID: d.ReadUint64()}
	d.ReadInto(value.ManifestHash[:])
	if err := d.Done(); err != nil {
		return Head{}, err
	}
	if value.GenerationID == 0 {
		return Head{}, recordcodec.ErrCorrupt
	}
	return value, nil
}
