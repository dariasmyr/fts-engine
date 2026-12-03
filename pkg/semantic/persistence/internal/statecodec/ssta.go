package statecodec

import (
	"context"
	"io"
	"math"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/internal/binio/record"
	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
)

// SSTA wire-format version. Semantic persistence predates production use, so
// old semantic state versions are intentionally not migrated.
const stateVersion = uint16(18)

const minimumRowBytes = record.Uint64Size + 3*record.StringLengthPrefixSize + record.Uint32Size + 2*record.Uint64Size

const (
	stateConfigUint32FieldCount   = 15
	stateUint64MetadataFieldCount = 3
	stateIndexIDSize              = 16

	stateConfigFixedSize    = stateConfigUint32FieldCount*record.Uint32Size + record.Uint64Size + 2*record.Uint8Size + record.Uint16Size
	statePipelineFlagSize   = record.Uint32Size
	statePipelineFixedSize  = 7*record.Uint32Size + 2*record.Uint64Size
	stateUint64MetadataSize = stateUint64MetadataFieldCount * record.Uint64Size
	stateFixedEncodedSize   = record.HeaderSize + stateIndexIDSize + stateConfigFixedSize + statePipelineFlagSize + stateUint64MetadataSize + record.Uint32Size + record.ChecksumSize

	stateSegmentFixedSize = record.Uint64Size + 2*record.Uint32Size
	stateRowFixedSize     = record.Uint64Size + record.Uint32Size + 2*record.Uint64Size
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
	limits record.Limits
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

func (s PreparedState) Write(ctx context.Context, writer io.Writer) (binio.FileRef, error) {
	if err := ctx.Err(); err != nil {
		return binio.FileRef{}, err
	}
	value := s.value
	e := record.NewOutput(writer, "SSTA", stateVersion, s.size, s.limits)
	e.WriteBytes(value.ID[:])
	encodeIndexConfig(e, value.Config)
	encodePipelineConfig(e, value.Pipeline, s.limits.MaxStringBytes)
	e.WriteUint64(uint64(value.IndexVersion))
	e.WriteUint64(uint64(value.MaxAllocatedVectorID))
	e.WriteUint64(uint64(value.NextSegmentID))
	e.WriteUint32(uint32(len(value.Segments)))
	for _, segment := range value.Segments {
		if err := ctx.Err(); err != nil {
			return binio.FileRef{}, err
		}
		e.WriteUint64(uint64(segment.ID))
		e.WriteUint32(uint32(len(segment.Rows)))
		e.WriteUint32(uint32(len(segment.LivenessWords)))
		for i, word := range segment.LivenessWords {
			e.WriteUint64(word)
			if err := e.Err(); err != nil {
				return binio.FileRef{}, err
			}
			if err := contextcheck.PeriodicError(ctx, i); err != nil {
				return binio.FileRef{}, err
			}
		}
		for i, row := range segment.Rows {
			e.WriteUint64(uint64(row.VectorID))
			encodeRef(e, row.Chunk, s.limits.MaxStringBytes)
			if err := e.Err(); err != nil {
				return binio.FileRef{}, err
			}
			if err := contextcheck.PeriodicError(ctx, i); err != nil {
				return binio.FileRef{}, err
			}
		}
	}
	if err := e.Err(); err != nil {
		return binio.FileRef{}, err
	}
	if err := ctx.Err(); err != nil {
		return binio.FileRef{}, err
	}
	return e.Finish()
}

// ReadState decodes and verifies an entire referenced SSTA record. The SHA
// check takes precedence over all codec errors, as it does for a slice read
// and verified before decoding.
func ReadState(ctx context.Context, reader io.Reader, expected binio.FileRef, limits Config) (IndexMetadata, error) {
	if expected.Size < record.ChecksumSize {
		return IndexMetadata{}, record.ErrCorrupt
	}
	if expected.Size > limits.MaxFileBytes || expected.Size > uint64(math.MaxInt) {
		return IndexMetadata{}, record.ErrLimitExceeded
	}
	frame := binio.NewReadFrame(ctx, reader, expected.Size)
	var d *record.Input
	headerErr := validateLimits(limits)
	if headerErr == nil {
		d, headerErr = record.NewStreamInput(frame, int(expected.Size)-record.ChecksumSize, "SSTA", stateVersion, limits.Limits)
	}
	var value IndexMetadata
	var decodeErr error
	if headerErr == nil {
		value, decodeErr = decodeState(d, limits)
	}
	ref, _, err := frame.Finish()
	if err == binio.ErrReadSize {
		return IndexMetadata{}, record.ErrCorrupt
	}
	if err != nil && err != binio.ErrChecksum {
		return IndexMetadata{}, err
	}
	if ref != expected {
		return IndexMetadata{}, record.ErrCorrupt
	}
	if headerErr != nil {
		return IndexMetadata{}, headerErr
	}
	if err == binio.ErrChecksum {
		return IndexMetadata{}, record.ErrCorrupt
	}
	if decodeErr != nil {
		return IndexMetadata{}, decodeErr
	}
	return value, nil
}

func decodeState(d *record.Input, limits Config) (IndexMetadata, error) {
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
		return IndexMetadata{}, record.ErrLimitExceeded
	}
	if countValue > uint64(d.Remaining()/stateSegmentFixedSize) {
		return IndexMetadata{}, record.ErrCorrupt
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
			return IndexMetadata{}, record.ErrLimitExceeded
		}
		if wordCountValue != (rowCountValue+63)/64 || wordCountValue > uint64(d.Remaining()/record.Uint64Size) {
			return IndexMetadata{}, record.ErrCorrupt
		}
		// Check the minimum payload for rows as well as words before allocating.
		remainingRowBytes := uint64(d.Remaining()) - wordCountValue*record.Uint64Size
		if rowCountValue > remainingRowBytes/minimumRowBytes {
			return IndexMetadata{}, record.ErrCorrupt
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
