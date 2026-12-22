// Package manifestcodec encodes and decodes manifest.bin (SMAN), which binds
// a generation to its metadata and immutable segment files. It does not open files.
package manifestcodec

import (
	"bytes"
	"crypto/sha256"
	"math"
	"unicode/utf8"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/internal/binio/record"
)

const manifestVersion = uint16(7)

const (
	fileReferenceEncodedSize = record.Uint64Size + sha256.Size
	manifestFixedEncodedSize = record.HeaderSize + 2*record.Uint64Size + sha256.Size + record.Uint32Size + fileReferenceEncodedSize + record.ChecksumSize
	manifestSegmentFixedSize = record.StringLengthPrefixSize + 2*fileReferenceEncodedSize
)

// SegmentRef references the immutable files that make up one persisted segment.
type SegmentRef struct {
	SegmentDirName string        // Content-addressed directory name under objects/segments.
	VectorsFile    binio.FileRef // Byte size and SHA-256 of vectors.bin.
	GraphFile      binio.FileRef // Byte size and SHA-256 of graph.bin.
}

// Manifest lists the segment files and metadata file of one generation.
type Manifest struct {
	GenerationID       uint64
	ParentGenerationID uint64
	ParentManifestHash [sha256.Size]byte
	Segments           []SegmentRef
	MetadataRef        binio.FileRef
}

func (m Manifest) validLineage() bool {
	return m.ParentGenerationID < m.GenerationID &&
		(m.ParentGenerationID == 0) == (m.ParentManifestHash == [sha256.Size]byte{})
}

func Encode(value Manifest, limits Config) ([]byte, binio.FileRef, error) {
	if err := limits.validateManifest(); err != nil {
		return nil, binio.FileRef{}, err
	}
	if !value.validLineage() || !value.MetadataRef.Valid() {
		return nil, binio.FileRef{}, record.ErrCorrupt
	}
	if len(value.Segments) > limits.MaxSegments || uint64(len(value.Segments)) > math.MaxUint32 {
		return nil, binio.FileRef{}, record.ErrLimitExceeded
	}

	expectedSize := uint64(manifestFixedEncodedSize)
	for i, segment := range value.Segments {
		if segment.SegmentDirName == "" || !utf8.ValidString(segment.SegmentDirName) {
			return nil, binio.FileRef{}, record.CodecErrorf(record.ErrCorrupt, "manifest segment %d has invalid object ID", i)
		}
		if len(segment.SegmentDirName) > limits.MaxStringBytes {
			return nil, binio.FileRef{}, record.ErrLimitExceeded
		}
		if !segment.VectorsFile.Valid() || !segment.GraphFile.Valid() {
			return nil, binio.FileRef{}, record.CodecErrorf(record.ErrCorrupt, "manifest segment %d has invalid file reference", i)
		}
		if !record.AccumulateEncodedSize(&expectedSize, manifestSegmentFixedSize) ||
			!record.AccumulateEncodedSize(&expectedSize, uint64(len(segment.SegmentDirName))) {
			return nil, binio.FileRef{}, record.ErrLimitExceeded
		}
	}

	var data bytes.Buffer
	if expectedSize <= min(limits.MaxFileBytes, uint64(math.MaxInt)) {
		data.Grow(int(expectedSize))
	}
	e := record.NewOutput(&data, "SMAN", manifestVersion, expectedSize, limits.Limits)
	e.WriteUint64(value.GenerationID)
	e.WriteUint64(value.ParentGenerationID)
	e.WriteBytes(value.ParentManifestHash[:])
	e.WriteUint32(uint32(len(value.Segments)))
	for _, segment := range value.Segments {
		e.WriteString(segment.SegmentDirName, limits.MaxStringBytes)
		encodeFileRef(e, segment.VectorsFile)
		encodeFileRef(e, segment.GraphFile)
	}
	encodeFileRef(e, value.MetadataRef)
	ref, err := e.Finish()
	if err != nil {
		return nil, binio.FileRef{}, err
	}
	return data.Bytes(), ref, nil
}

func Decode(data []byte, limits Config) (Manifest, error) {
	if err := limits.validateManifest(); err != nil {
		return Manifest{}, err
	}

	d, err := record.NewInput(data, "SMAN", manifestVersion, limits.Limits)
	if err != nil {
		return Manifest{}, err
	}

	value := Manifest{GenerationID: d.ReadUint64()}
	value.ParentGenerationID = d.ReadUint64()
	d.ReadInto(value.ParentManifestHash[:])
	countValue := uint64(d.ReadUint32())
	if countValue > uint64(limits.MaxSegments) {
		return Manifest{}, record.CodecErrorf(record.ErrLimitExceeded, "manifest segment count %d exceeds limit %d", countValue, limits.MaxSegments)
	}

	Remaining := d.Remaining() - fileReferenceEncodedSize
	if Remaining < 0 || countValue > uint64(Remaining/manifestSegmentFixedSize) {
		return Manifest{}, record.ErrCorrupt
	}

	value.Segments = make([]SegmentRef, int(countValue))
	for i := range value.Segments {
		segment := SegmentRef{
			SegmentDirName: d.ReadString(),
			VectorsFile:    decodeFileRef(d),
			GraphFile:      decodeFileRef(d),
		}
		if err := d.Err(); err != nil {
			return Manifest{}, err
		}
		if segment.SegmentDirName == "" || !segment.VectorsFile.Valid() || !segment.GraphFile.Valid() {
			return Manifest{}, record.ErrCorrupt
		}
		value.Segments[i] = segment
	}

	value.MetadataRef = decodeFileRef(d)
	if err := d.Done(); err != nil {
		return Manifest{}, err
	}
	if !value.validLineage() || !value.MetadataRef.Valid() {
		return Manifest{}, record.ErrCorrupt
	}
	return value, nil
}
