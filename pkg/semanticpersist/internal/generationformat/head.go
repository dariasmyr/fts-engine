package generationformat

import (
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

	e := recordcodec.NewEncoder("SCUR", headVersion, headEncodedSize, limits)
	e.WriteUint64(value.GenerationID)
	e.WriteBytes(value.ManifestHash[:])
	data, _, err := e.Finish()
	return data, err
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
	copy(value.ManifestHash[:], d.ReadBytes(sha256.Size))
	if err := d.Done(); err != nil {
		return Head{}, err
	}
	if value.GenerationID == 0 {
		return Head{}, recordcodec.ErrCorrupt
	}
	return value, nil
}
