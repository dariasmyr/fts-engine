package generationcodec

import (
	"bytes"
	"crypto/sha256"
	"math"
	"unicode/utf8"

	"github.com/dariasmyr/fts-engine/v2/internal/binio/record"
)

const manifestVersion = uint16(6)

const (
	fileReferenceEncodedSize = record.Uint64Size + sha256.Size
	manifestFixedEncodedSize = record.HeaderSize + record.Uint64Size + record.Uint32Size + fileReferenceEncodedSize + record.ChecksumSize
	manifestSegmentFixedSize = record.StringLengthPrefixSize + 2*fileReferenceEncodedSize
)

// SegmentRef references the immutable files that make up one persisted segment.
type SegmentRef struct {
	ObjectID string
	Vectors  FileRef
	Graph    FileRef
}

// Manifest lists the segment files and metadata file of one generation.
type Manifest struct {
	GenerationID uint64
	Segments     []SegmentRef
	MetadataRef  FileRef
}

func EncodeManifest(value Manifest, limits Config) ([]byte, FileRef, error) {
	if err := limits.validateManifest(); err != nil {
		return nil, FileRef{}, err
	}
	if value.GenerationID == 0 || !value.MetadataRef.Valid() {
		return nil, FileRef{}, record.ErrCorrupt
	}
	if len(value.Segments) > limits.MaxSegments || uint64(len(value.Segments)) > math.MaxUint32 {
		return nil, FileRef{}, record.ErrLimitExceeded
	}

	expectedSize := uint64(manifestFixedEncodedSize)
	for i, segment := range value.Segments {
		if segment.ObjectID == "" || !utf8.ValidString(segment.ObjectID) {
			return nil, FileRef{}, record.CodecErrorf(record.ErrCorrupt, "manifest segment %d has invalid object ID", i)
		}
		if len(segment.ObjectID) > limits.MaxStringBytes {
			return nil, FileRef{}, record.ErrLimitExceeded
		}
		if !segment.Vectors.Valid() || !segment.Graph.Valid() {
			return nil, FileRef{}, record.CodecErrorf(record.ErrCorrupt, "manifest segment %d has invalid file reference", i)
		}
		if !record.AccumulateEncodedSize(&expectedSize, manifestSegmentFixedSize) ||
			!record.AccumulateEncodedSize(&expectedSize, uint64(len(segment.ObjectID))) {
			return nil, FileRef{}, record.ErrLimitExceeded
		}
	}

	var data bytes.Buffer
	if expectedSize <= min(limits.MaxFileBytes, uint64(math.MaxInt)) {
		data.Grow(int(expectedSize))
	}
	e := record.NewOutput(&data, "SMAN", manifestVersion, expectedSize, limits.Limits)
	e.WriteUint64(value.GenerationID)
	e.WriteUint32(uint32(len(value.Segments)))
	for _, segment := range value.Segments {
		e.WriteString(segment.ObjectID, limits.MaxStringBytes)
		encodeFileRef(e, segment.Vectors)
		encodeFileRef(e, segment.Graph)
	}
	encodeFileRef(e, value.MetadataRef)
	ref, err := e.Finish()
	if err != nil {
		return nil, FileRef{}, err
	}
	return data.Bytes(), ref, nil
}

func DecodeManifest(data []byte, limits Config) (Manifest, error) {
	if err := limits.validateManifest(); err != nil {
		return Manifest{}, err
	}

	d, err := record.NewInput(data, "SMAN", manifestVersion, limits.Limits)
	if err != nil {
		return Manifest{}, err
	}

	value := Manifest{GenerationID: d.ReadUint64()}
	countValue := uint64(d.ReadUint32())
	if countValue > uint64(limits.MaxSegments) {
		return Manifest{}, record.ErrLimitExceeded
	}

	Remaining := d.Remaining() - fileReferenceEncodedSize
	if Remaining < 0 || countValue > uint64(Remaining/manifestSegmentFixedSize) {
		return Manifest{}, record.ErrCorrupt
	}

	value.Segments = make([]SegmentRef, int(countValue))
	for i := range value.Segments {
		segment := SegmentRef{
			ObjectID: d.ReadString(),
			Vectors:  decodeFileRef(d),
			Graph:    decodeFileRef(d),
		}
		if err := d.Err(); err != nil {
			return Manifest{}, err
		}
		if segment.ObjectID == "" || !segment.Vectors.Valid() || !segment.Graph.Valid() {
			return Manifest{}, record.ErrCorrupt
		}
		value.Segments[i] = segment
	}

	value.MetadataRef = decodeFileRef(d)
	if err := d.Done(); err != nil {
		return Manifest{}, err
	}
	if value.GenerationID == 0 || !value.MetadataRef.Valid() {
		return Manifest{}, record.ErrCorrupt
	}
	return value, nil
}
