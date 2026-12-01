package generationformat

import (
	"bytes"
	"crypto/sha256"
	"math"
	"unicode/utf8"

	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/recordcodec"
)

const manifestVersion = uint16(6)

const (
	fileReferenceEncodedSize = recordcodec.Uint64Size + sha256.Size
	manifestFixedEncodedSize = recordcodec.HeaderSize + recordcodec.Uint64Size + recordcodec.Uint32Size + fileReferenceEncodedSize + recordcodec.ChecksumSize
	manifestSegmentFixedSize = recordcodec.StringLengthPrefixSize + 2*fileReferenceEncodedSize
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
		return nil, FileRef{}, recordcodec.ErrCorrupt
	}
	if len(value.Segments) > limits.MaxSegments || uint64(len(value.Segments)) > math.MaxUint32 {
		return nil, FileRef{}, recordcodec.ErrLimitExceeded
	}

	expectedSize := uint64(manifestFixedEncodedSize)
	for i, segment := range value.Segments {
		if segment.ObjectID == "" || !utf8.ValidString(segment.ObjectID) {
			return nil, FileRef{}, recordcodec.CodecErrorf(recordcodec.ErrCorrupt, "manifest segment %d has invalid object ID", i)
		}
		if len(segment.ObjectID) > limits.MaxStringBytes {
			return nil, FileRef{}, recordcodec.ErrLimitExceeded
		}
		if !segment.Vectors.Valid() || !segment.Graph.Valid() {
			return nil, FileRef{}, recordcodec.CodecErrorf(recordcodec.ErrCorrupt, "manifest segment %d has invalid file reference", i)
		}
		if !recordcodec.AccumulateEncodedSize(&expectedSize, manifestSegmentFixedSize) ||
			!recordcodec.AccumulateEncodedSize(&expectedSize, uint64(len(segment.ObjectID))) {
			return nil, FileRef{}, recordcodec.ErrLimitExceeded
		}
	}

	var data bytes.Buffer
	if expectedSize <= min(limits.MaxFileBytes, uint64(math.MaxInt)) {
		data.Grow(int(expectedSize))
	}
	e := recordcodec.NewEncoder(&data, "SMAN", manifestVersion, expectedSize, limits.Limits)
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

	d, err := recordcodec.NewDecoder(data, "SMAN", manifestVersion, limits.Limits)
	if err != nil {
		return Manifest{}, err
	}

	value := Manifest{GenerationID: d.ReadUint64()}
	countValue := uint64(d.ReadUint32())
	if countValue > uint64(limits.MaxSegments) {
		return Manifest{}, recordcodec.ErrLimitExceeded
	}

	Remaining := d.Remaining() - fileReferenceEncodedSize
	if Remaining < 0 || countValue > uint64(Remaining/manifestSegmentFixedSize) {
		return Manifest{}, recordcodec.ErrCorrupt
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
			return Manifest{}, recordcodec.ErrCorrupt
		}
		value.Segments[i] = segment
	}

	value.MetadataRef = decodeFileRef(d)
	if err := d.Done(); err != nil {
		return Manifest{}, err
	}
	if value.GenerationID == 0 || !value.MetadataRef.Valid() {
		return Manifest{}, recordcodec.ErrCorrupt
	}
	return value, nil
}
