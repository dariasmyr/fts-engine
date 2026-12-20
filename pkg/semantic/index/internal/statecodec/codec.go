package statecodec

import (
	"context"
	"io"
	"math"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/internal/binio/record"
	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
)

// SSTA wire-format version. Semantic persistence predates production use, so
// old semantic state versions are intentionally not migrated.
const stateVersion = uint16(18)

const minimumRowBytes = record.Uint64Size + 3*record.StringLengthPrefixSize + record.Uint32Size + 2*record.Uint64Size

const (
	stateConfigUint32FieldCount   = 15
	stateUint64MetadataFieldCount = 3
	indexIDSize                   = 16

	stateConfigFixedSize    = stateConfigUint32FieldCount*record.Uint32Size + record.Uint64Size + 2*record.Uint8Size + record.Uint16Size
	statePipelineFlagSize   = record.Uint32Size
	statePipelineFixedSize  = 7*record.Uint32Size + 2*record.Uint64Size
	stateUint64MetadataSize = stateUint64MetadataFieldCount * record.Uint64Size
	fixedEncodedSize        = record.HeaderSize + indexIDSize + stateConfigFixedSize + statePipelineFlagSize + stateUint64MetadataSize + record.Uint32Size + record.ChecksumSize

	stateSegmentFixedSize = record.Uint64Size + 2*record.Uint32Size
	stateRowFixedSize     = record.Uint64Size + record.Uint32Size + 2*record.Uint64Size
)

// Prepared holds the wire-validated metadata and its exact encoded size.
// The caller must not edit the borrowed detached snapshot while using it.
type Prepared[T Source] struct {
	value  T
	limits record.Limits
	size   uint64
}

func Prepare[T Source](value T, limits Limits) (Prepared[T], error) {
	if err := validateLimits(limits); err != nil {
		return Prepared[T]{}, err
	}
	expectedSize, err := indexStateSize(value, limits)
	if err != nil {
		return Prepared[T]{}, err
	}
	return Prepared[T]{value: value, limits: limits.Limits, size: expectedSize}, nil
}

// Metadata returns the borrowed domain metadata for reference validation.
func (s Prepared[T]) Metadata() T { return s.value }

func (s Prepared[T]) Size() uint64 { return s.size }

func (s Prepared[T]) Write(ctx context.Context, writer io.Writer) (binio.FileRef, error) {
	if err := ctx.Err(); err != nil {
		return binio.FileRef{}, err
	}
	value := s.value.Header()
	e := record.NewOutput(writer, "SSTA", stateVersion, s.size, s.limits)
	e.WriteBytes(value.ID[:])
	encodeIndexConfig(e, value.Config)
	encodePipelineConfig(e, value.Pipeline, s.limits.MaxStringBytes)
	e.WriteUint64(value.IndexVersion)
	e.WriteUint64(value.MaxAllocatedVectorID)
	e.WriteUint64(value.NextSegmentID)
	e.WriteUint32(uint32(value.SegmentCount))
	for n := range value.SegmentCount {
		segment := s.value.Segment(n)
		if err := ctx.Err(); err != nil {
			return binio.FileRef{}, err
		}
		e.WriteUint64(segment.ID)
		e.WriteUint32(uint32(segment.RowCount))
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
		for i := range segment.RowCount {
			encodeRow(e, s.value.Row(n, i), s.limits.MaxStringBytes)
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

// Read decodes and verifies an entire referenced SSTA record. The SHA
// check takes precedence over all codec errors, as it does for a slice read
// and verified before decoding.
func Read(ctx context.Context, reader io.Reader, expected binio.FileRef, limits Limits, dst Destination) error {
	if expected.Size < record.ChecksumSize {
		return record.ErrCorrupt
	}
	if expected.Size > limits.MaxFileBytes || expected.Size > uint64(math.MaxInt) {
		return record.ErrLimitExceeded
	}
	frame := binio.NewReadFrame(ctx, reader, expected.Size)
	var d *record.Input
	headerErr := validateLimits(limits)
	if headerErr == nil {
		d, headerErr = record.NewStreamInput(frame, int(expected.Size)-record.ChecksumSize, "SSTA", stateVersion, limits.Limits)
	}

	var decodeErr error
	if headerErr == nil {
		decodeErr = decodeStateRecord(d, limits, dst)
	}
	ref, _, err := frame.Finish()
	if err == binio.ErrReadSize {
		return record.ErrCorrupt
	}
	if err != nil && err != binio.ErrChecksum {
		return err
	}
	if ref != expected {
		return record.ErrCorrupt
	}
	if headerErr != nil {
		return headerErr
	}
	if err == binio.ErrChecksum {
		return record.ErrCorrupt
	}
	return decodeErr
}

func decodeStateRecord(d *record.Input, limits Limits, dst Destination) error {
	var value Header
	d.ReadInto(value.ID[:])
	value.Config = decodeIndexConfig(d)
	value.Pipeline = decodePipelineConfig(d)
	value.IndexVersion = d.ReadUint64()
	value.MaxAllocatedVectorID = d.ReadUint64()
	value.NextSegmentID = d.ReadUint64()
	countValue := uint64(d.ReadUint32())
	if err := d.Err(); err != nil {
		return err
	}
	if countValue > uint64(limits.MaxSegments) {
		return record.CodecErrorf(record.ErrLimitExceeded, "state segment count %d exceeds limit %d", countValue, limits.MaxSegments)
	}
	if countValue > uint64(d.Remaining()/stateSegmentFixedSize) {
		return record.ErrCorrupt
	}
	value.SegmentCount = int(countValue)
	dst.Init(value)
	totalRows := 0
	for i := range value.SegmentCount {
		segment := Segment{ID: d.ReadUint64()}
		rowCountValue, wordCountValue := uint64(d.ReadUint32()), uint64(d.ReadUint32())
		if err := d.Err(); err != nil {
			return err
		}
		if rowCountValue > uint64(limits.MaxVectors-totalRows) {
			return record.CodecErrorf(record.ErrLimitExceeded, "state row count %d exceeds MaxVectors=%d at segment %d", uint64(totalRows)+rowCountValue, limits.MaxVectors, i)
		}
		if wordCountValue != (rowCountValue+63)/64 || wordCountValue > uint64(d.Remaining()/record.Uint64Size) {
			return record.ErrCorrupt
		}
		// Check the minimum payload for rows as well as words before allocating.
		remainingRowBytes := uint64(d.Remaining()) - wordCountValue*record.Uint64Size
		if rowCountValue > remainingRowBytes/minimumRowBytes {
			return record.ErrCorrupt
		}
		rowCount, wordCount := int(rowCountValue), int(wordCountValue)
		segment.LivenessWords = make([]uint64, wordCount)
		for j := range segment.LivenessWords {
			segment.LivenessWords[j] = d.ReadUint64()
		}
		if err := d.Err(); err != nil {
			return err
		}
		segment.RowCount = rowCount
		dst.InitSegment(i, segment)
		for j := range rowCount {
			row := decodeRow(d)
			if err := d.Err(); err != nil {
				return err
			}
			dst.SetRow(i, j, row)
		}
		totalRows += rowCount
	}
	if err := d.Done(); err != nil {
		return err
	}
	_, err := indexStateSize(dst, limits)
	return err
}

// Decode verifies a complete SSTA byte slice and populates dst.
func Decode(data []byte, limits Limits, dst Destination) error {
	if err := validateLimits(limits); err != nil {
		return err
	}
	d, err := record.NewInput(data, "SSTA", stateVersion, limits.Limits)
	if err != nil {
		return err
	}
	return decodeStateRecord(d, limits, dst)
}
