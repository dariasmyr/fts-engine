package ssta

import (
	"bytes"
	"context"
	"io"
	"math"

	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
	"github.com/dariasmyr/fts-engine/v2/internal/format"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/recordcodec"
)

// SSTA wire-format version. Semantic persistence predates production use, so
// old semantic state versions are intentionally not migrated.
const stateVersion = uint16(18)

const minimumRowBytes = recordcodec.Uint64Size + 3*recordcodec.StringLengthPrefixSize + recordcodec.Uint32Size + 2*recordcodec.Uint64Size

const (
	stateConfigUint32FieldCount   = 15
	stateUint64MetadataFieldCount = 3
	stateIndexIDSize              = 16

	stateConfigFixedSize    = stateConfigUint32FieldCount*recordcodec.Uint32Size + recordcodec.Uint64Size + 2*recordcodec.Uint8Size + recordcodec.Uint16Size
	statePipelineFlagSize   = recordcodec.Uint32Size
	statePipelineFixedSize  = 7*recordcodec.Uint32Size + 2*recordcodec.Uint64Size
	stateUint64MetadataSize = stateUint64MetadataFieldCount * recordcodec.Uint64Size
	stateFixedEncodedSize   = recordcodec.HeaderSize + stateIndexIDSize + stateConfigFixedSize + statePipelineFlagSize + stateUint64MetadataSize + recordcodec.Uint32Size + recordcodec.ChecksumSize

	stateSegmentFixedSize = recordcodec.Uint64Size + 2*recordcodec.Uint32Size
	stateRowFixedSize     = recordcodec.Uint64Size + recordcodec.Uint32Size + 2*recordcodec.Uint64Size
)

// IndexMetadata is the persisted SSTA record. It includes the domain metadata
// and the optional model pipeline needed to restore a service.
type IndexMetadata struct {
	index.IndexMetadata
	Pipeline *service.PipelineConfig
}

// PreparedState holds the wire-validated metadata and its exact encoded size.
// The caller must not edit the borrowed detached snapshot while using it.
type PreparedState struct {
	value  IndexMetadata
	limits recordcodec.Limits
	size   uint64
}

func PrepareState(value IndexMetadata, limits Config) (PreparedState, error) {
	if err := validateLimits(limits); err != nil {
		return PreparedState{}, err
	}
	expectedSize, err := indexStateSize(value, limits)
	if err != nil {
		return PreparedState{}, err
	}
	return PreparedState{value: value, limits: limits.Limits, size: expectedSize}, nil
}

// Metadata returns the borrowed domain metadata for reference validation.
func (s PreparedState) Metadata() index.IndexMetadata { return s.value.IndexMetadata }

func (s PreparedState) Write(ctx context.Context, writer io.Writer) (format.FileRef, error) {
	if err := ctx.Err(); err != nil {
		return format.FileRef{}, err
	}
	value := s.value
	e := recordcodec.NewEncoder(writer, "SSTA", stateVersion, s.size, s.limits)
	e.WriteBytes(value.ID[:])
	encodeIndexConfig(e, value.Config)
	encodePipelineConfig(e, value.Pipeline, s.limits.MaxStringBytes)
	e.WriteUint64(uint64(value.IndexVersion))
	e.WriteUint64(uint64(value.MaxAllocatedVectorID))
	e.WriteUint64(uint64(value.NextSegmentID))
	e.WriteUint32(uint32(len(value.Segments)))
	for _, segment := range value.Segments {
		if err := ctx.Err(); err != nil {
			return format.FileRef{}, err
		}
		e.WriteUint64(uint64(segment.ID))
		e.WriteUint32(uint32(len(segment.Rows)))
		e.WriteUint32(uint32(len(segment.LivenessWords)))
		for i, word := range segment.LivenessWords {
			e.WriteUint64(word)
			if err := e.Err(); err != nil {
				return format.FileRef{}, err
			}
			if err := contextcheck.PeriodicError(ctx, i); err != nil {
				return format.FileRef{}, err
			}
		}
		for i, row := range segment.Rows {
			e.WriteUint64(uint64(row.VectorID))
			encodeRef(e, row.Chunk, s.limits.MaxStringBytes)
			if err := e.Err(); err != nil {
				return format.FileRef{}, err
			}
			if err := contextcheck.PeriodicError(ctx, i); err != nil {
				return format.FileRef{}, err
			}
		}
	}
	if err := e.Err(); err != nil {
		return format.FileRef{}, err
	}
	if err := ctx.Err(); err != nil {
		return format.FileRef{}, err
	}
	return e.Finish()
}

func EncodeState(value IndexMetadata, limits Config) ([]byte, format.FileRef, error) {
	state, err := PrepareState(value, limits)
	if err != nil {
		return nil, format.FileRef{}, err
	}
	var data bytes.Buffer
	if state.size <= uint64(math.MaxInt) {
		data.Grow(int(state.size))
	}
	ref, err := state.Write(context.Background(), &data)
	if err != nil {
		return nil, format.FileRef{}, err
	}
	return data.Bytes(), ref, nil
}

func DecodeState(data []byte, limits Config) (IndexMetadata, error) {
	if err := validateLimits(limits); err != nil {
		return IndexMetadata{}, err
	}
	d, err := recordcodec.NewDecoder(data, "SSTA", stateVersion, limits.Limits)
	if err != nil {
		return IndexMetadata{}, err
	}
	return decodeState(d, limits)
}

// ReadState decodes and verifies an entire referenced SSTA record. The SHA
// check takes precedence over all codec errors, as it does for a slice read
// and verified before decoding.
func ReadState(ctx context.Context, reader io.Reader, expected format.FileRef, limits Config) (IndexMetadata, error) {
	if expected.Size < recordcodec.ChecksumSize {
		return IndexMetadata{}, recordcodec.ErrCorrupt
	}
	if expected.Size > limits.MaxFileBytes || expected.Size > uint64(math.MaxInt) {
		return IndexMetadata{}, recordcodec.ErrLimitExceeded
	}
	frame := format.NewReadFrame(ctx, reader, expected.Size)
	var d *recordcodec.Decoder
	headerErr := validateLimits(limits)
	if headerErr == nil {
		d, headerErr = recordcodec.NewStreamDecoder(frame, int(expected.Size)-recordcodec.ChecksumSize, "SSTA", stateVersion, limits.Limits)
	}
	var value IndexMetadata
	var decodeErr error
	if headerErr == nil {
		value, decodeErr = decodeState(d, limits)
	}
	ref, _, err := frame.Finish()
	if err == format.ErrReadSize {
		return IndexMetadata{}, recordcodec.ErrCorrupt
	}
	if err != nil && err != format.ErrChecksum {
		return IndexMetadata{}, err
	}
	if ref != expected {
		return IndexMetadata{}, recordcodec.ErrCorrupt
	}
	if headerErr != nil {
		return IndexMetadata{}, headerErr
	}
	if err == format.ErrChecksum {
		return IndexMetadata{}, recordcodec.ErrCorrupt
	}
	if decodeErr != nil {
		return IndexMetadata{}, decodeErr
	}
	return value, nil
}

func decodeState(d *recordcodec.Decoder, limits Config) (IndexMetadata, error) {
	value := IndexMetadata{}
	d.ReadInto(value.ID[:])
	value.Config = decodeIndexConfig(d)
	value.Pipeline = decodePipelineConfig(d)
	value.IndexVersion = index.IndexVersion(d.ReadUint64())
	value.MaxAllocatedVectorID = index.VectorID(d.ReadUint64())
	value.NextSegmentID = index.SegmentID(d.ReadUint64())
	countValue := uint64(d.ReadUint32())
	if err := d.Err(); err != nil {
		return IndexMetadata{}, err
	}
	if countValue > uint64(limits.MaxSegments) {
		return IndexMetadata{}, recordcodec.ErrLimitExceeded
	}
	if countValue > uint64(d.Remaining()/stateSegmentFixedSize) {
		return IndexMetadata{}, recordcodec.ErrCorrupt
	}
	value.Segments = make([]index.SegmentMetadata, int(countValue))
	totalRows := 0
	for i := range value.Segments {
		segment := index.SegmentMetadata{ID: index.SegmentID(d.ReadUint64())}
		rowCountValue, wordCountValue := uint64(d.ReadUint32()), uint64(d.ReadUint32())
		if err := d.Err(); err != nil {
			return IndexMetadata{}, err
		}
		if rowCountValue > uint64(limits.MaxVectors-totalRows) {
			return IndexMetadata{}, recordcodec.ErrLimitExceeded
		}
		if wordCountValue != (rowCountValue+63)/64 || wordCountValue > uint64(d.Remaining()/recordcodec.Uint64Size) {
			return IndexMetadata{}, recordcodec.ErrCorrupt
		}
		// Check the minimum payload for rows as well as words before allocating.
		remainingRowBytes := uint64(d.Remaining()) - wordCountValue*recordcodec.Uint64Size
		if rowCountValue > remainingRowBytes/minimumRowBytes {
			return IndexMetadata{}, recordcodec.ErrCorrupt
		}
		rowCount, wordCount := int(rowCountValue), int(wordCountValue)
		segment.LivenessWords = make([]uint64, wordCount)
		for j := range segment.LivenessWords {
			segment.LivenessWords[j] = d.ReadUint64()
		}
		segment.Rows = make([]index.VectorRow, rowCount)
		for j := range segment.Rows {
			segment.Rows[j] = index.VectorRow{VectorID: index.VectorID(d.ReadUint64()), Chunk: decodeRef(d)}
			if err := d.Err(); err != nil {
				return IndexMetadata{}, err
			}
		}
		totalRows += rowCount
		value.Segments[i] = segment
	}
	if err := d.Done(); err != nil {
		return IndexMetadata{}, err
	}
	if _, err := indexStateSize(value, limits); err != nil {
		return IndexMetadata{}, err
	}
	return value, nil
}
