package store

import (
	"context"
	"encoding/binary"
	"io"
	"math"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// 32 rows at 768 dimensions. Larger blocks saved less than 0.6% in corpus
// Load measurements relative to this size and increase per-segment scratch.
const readBlockBytes = 96 << 10

// Read decodes one complete SVEC file from a reader positioned at its start.
// Size is the complete, independently known length including the CRC footer.
// The reader must reach EOF at that length. Read does not close it.
func Read(ctx context.Context, reader io.Reader, size uint64, limits FileLimits) (*Dense, FileMetadata, error) {
	if ctx == nil {
		return nil, FileMetadata{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, FileMetadata{}, err
	}
	if err := limits.validate(); err != nil {
		return nil, FileMetadata{}, err
	}
	if reader == nil || size < FileOverhead {
		return nil, FileMetadata{}, ErrCorruptFile
	}
	frame := binio.NewReadFrame(ctx, reader, size)
	var header [vectorHeaderSize]byte
	_, headerErr := io.ReadFull(frame, header[:])
	if headerErr == nil {
		headerErr = validateReadHeader(header[:])
	}
	var store *Dense
	var decodeErr error
	if headerErr == nil {
		store, decodeErr = readDenseIntoHeap(ctx, frame, header[:], size, limits)
	}
	ref, checksum, err := frame.Finish()
	if err == binio.ErrReadSize {
		return nil, FileMetadata{}, ErrCorruptFile
	}
	if err != nil && err != binio.ErrChecksum {
		return nil, FileMetadata{}, err
	}
	if headerErr != nil {
		return nil, FileMetadata{}, headerErr
	}
	if err == binio.ErrChecksum {
		return nil, FileMetadata{}, ErrCorruptFile
	}
	if decodeErr != nil {
		return nil, FileMetadata{}, decodeErr
	}
	return store, FileMetadata{FileRef: ref, CRC32: checksum}, nil
}

func validateReadHeader(data []byte) error {
	if string(data[vectorHeaderMagicOffset:vectorHeaderVersionOffset]) != vectorMagic {
		return ErrCorruptFile
	}
	version := binary.LittleEndian.Uint16(data[vectorHeaderVersionOffset:vectorHeaderSizeOffset])
	if version != vectorVersion {
		return ErrUnsupportedVersion
	}
	if binary.LittleEndian.Uint16(data[vectorHeaderSizeOffset:vectorHeaderDimensionsOffset]) != vectorHeaderSize ||
		data[vectorHeaderReservedOffset] != 0 || data[vectorHeaderReservedOffset+1] != 0 ||
		binary.LittleEndian.Uint64(data[vectorHeaderTailOffset:vectorHeaderSize]) != 0 {
		return ErrCorruptFile
	}
	if binary.LittleEndian.Uint32(data[vectorHeaderReservedPolicyOffset:vectorHeaderVectorBytesOffset]) != 0 {
		return ErrCorruptFile
	}
	return nil
}

// decodeVectorSpecAndCount reads the spec and vector count from the SVEC header.
// It checks that the vectors fit the configured limits and exactly fill the payload.
func decodeVectorSpecAndCount(data []byte, size uint64, limits FileLimits) (vector.Spec, int, error) {
	dimensions := int(binary.LittleEndian.Uint32(data[vectorHeaderDimensionsOffset:vectorHeaderMetricOffset]))
	metric := vector.Metric(data[vectorHeaderMetricOffset])
	normalization := vector.Normalization(data[vectorHeaderNormalizationOffset])
	count := uint64(binary.LittleEndian.Uint32(data[vectorHeaderCountOffset:vectorHeaderReservedPolicyOffset]))
	vectorBytes := binary.LittleEndian.Uint64(data[vectorHeaderVectorBytesOffset:vectorHeaderTailOffset])
	if dimensions <= 0 || dimensions > limits.MaxDimensions ||
		count > uint64(limits.MaxVectors) ||
		vectorBytes > limits.MaxVectorBytes {
		return vector.Spec{}, 0, ErrLimitExceeded
	}

	expectedComponents, ok := binio.CheckedMultiplyUint64(count, uint64(dimensions))
	if !ok || expectedComponents > uint64(math.MaxInt) {
		return vector.Spec{}, 0, ErrLimitExceeded
	}
	expectedBytes, ok := binio.CheckedMultiplyUint64(expectedComponents, float32ByteSize)
	if !ok || expectedBytes > uint64(math.MaxInt) {
		return vector.Spec{}, 0, ErrLimitExceeded
	}
	if expectedBytes != vectorBytes {
		return vector.Spec{}, 0, ErrCorruptFile
	}
	expectedSize, ok := binio.CheckedAddUint64(FileOverhead, vectorBytes)
	if !ok {
		return vector.Spec{}, 0, ErrLimitExceeded
	}
	if expectedSize != size {
		return vector.Spec{}, 0, ErrCorruptFile
	}

	spec, err := vector.NewSpec(dimensions, metric)
	if err != nil || spec.Normalization() != normalization {
		return vector.Spec{}, 0, ErrCorruptFile
	}
	return spec, int(count), nil
}

func readDenseIntoHeap(ctx context.Context, reader io.Reader, header []byte, size uint64, limits FileLimits) (*Dense, error) {
	spec, vectorCount, err := decodeVectorSpecAndCount(header, size, limits)
	if err != nil {
		return nil, err
	}
	vectorStore, err := NewMutable(spec.Dimensions(), spec.Metric(), vectorCount)
	if err != nil {
		return nil, ErrCorruptFile
	}
	if vectorCount != 0 {
		if err := readVectorsIntoStore(ctx, reader, vectorStore, vectorCount, spec.Dimensions()); err != nil {
			return nil, err
		}
	}
	store, err := vectorStore.Seal()
	if err != nil {
		return nil, fileErrorf(ErrCorruptFile, "vector storage is invalid: %v", err)
	}
	return store, nil
}

func readVectorsIntoStore(ctx context.Context, reader io.Reader, dst *Mutable, count, dimensions int) error {
	rowBytes := dimensions * float32ByteSize
	batchRows := min(count, readBlockBytes/rowBytes)
	if batchRows == 0 {
		// A wide row is itself larger than the scratch budget. Decode it
		// into unpublished mutable storage and apply the same validation.
		return readWideVectors(reader, dst, count)
	}
	block := make([]byte, batchRows*rowBytes)
	for start := 0; start < count; {
		n := min(batchRows, count-start)
		if _, err := io.ReadFull(reader, block[:n*rowBytes]); err != nil {
			return err
		}
		for i := range n {
			if err := contextcheck.PeriodicError(ctx, start+i); err != nil {
				return err
			}
			row := dst.state.appendRow()
			decodeFloats(row, block[i*rowBytes:(i+1)*rowBytes])
			if err := validateStoredRow(dst.state.spec, row); err != nil {
				return fileErrorf(ErrCorruptFile, "vector row %d is invalid: %v", start+i, err)
			}
		}
		start += n
	}
	return nil
}

func readWideVectors(reader io.Reader, dst *Mutable, count int) error {
	block := make([]byte, readBlockBytes)
	for i := range count {
		row := dst.state.appendRow()
		for start := 0; start < len(row); {
			n := min(len(block)/float32ByteSize, len(row)-start)
			if _, err := io.ReadFull(reader, block[:n*float32ByteSize]); err != nil {
				return err
			}
			decodeFloats(row[start:start+n], block)
			start += n
		}
		if err := validateStoredRow(dst.state.spec, row); err != nil {
			return fileErrorf(ErrCorruptFile, "vector row %d is invalid: %v", i, err)
		}
	}
	return nil
}

func decodeFloats(dst []float32, data []byte) {
	data = data[:len(dst)*float32ByteSize]
	for i := range dst {
		dst[i] = math.Float32frombits(binary.LittleEndian.Uint32(data[i*float32ByteSize:]))
	}
}
