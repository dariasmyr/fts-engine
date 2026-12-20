package vector

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
)

// 32 rows at 768 dimensions. Larger blocks saved less than 0.6% in corpus
// Load measurements relative to this size and increase per-segment scratch.
const readBlockBytes = 96 << 10

// Read decodes one complete SVEC file from a reader positioned at its start.
// Size is the complete, independently known length including the CRC footer.
// The reader must reach EOF at that length. Read does not close it.
func Read(ctx context.Context, reader io.Reader, size uint64, limits FileLimits) (*Float32Matrix, FileMetadata, error) {
	var store *Float32Matrix
	meta, err := readSVEC(ctx, reader, size, limits, func(frame io.Reader, header []byte) error {
		var err error
		store, err = readFloat32Rows(ctx, frame, header, size, limits)
		return err
	})
	if err != nil {
		return nil, FileMetadata{}, err
	}
	return store, meta, nil
}

func readSVEC(ctx context.Context, reader io.Reader, size uint64, limits FileLimits, decode func(io.Reader, []byte) error) (FileMetadata, error) {
	if ctx == nil {
		return FileMetadata{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return FileMetadata{}, err
	}
	if err := limits.validate(); err != nil {
		return FileMetadata{}, err
	}
	if reader == nil || size < FileOverhead {
		return FileMetadata{}, ErrCorruptFile
	}
	frame := binio.NewReadFrame(ctx, reader, size)
	var header [vectorHeaderSize]byte
	_, headerErr := io.ReadFull(frame, header[:])
	if headerErr == nil {
		headerErr = validateReadHeader(header[:])
	}
	var decodeErr error
	if headerErr == nil {
		decodeErr = decode(frame, header[:])
	}
	ref, checksum, err := frame.Finish()
	if err == binio.ErrReadSize {
		return FileMetadata{}, fmt.Errorf("%w: expected %d bytes", ErrCorruptFile, size)
	}
	if err != nil && err != binio.ErrChecksum {
		return FileMetadata{}, err
	}
	if headerErr != nil {
		return FileMetadata{}, headerErr
	}
	if err == binio.ErrChecksum {
		return FileMetadata{}, fmt.Errorf("%w: checksum mismatch", ErrCorruptFile)
	}
	if decodeErr != nil {
		return FileMetadata{}, decodeErr
	}
	return FileMetadata{FileRef: ref, CRC32: checksum}, nil
}

func validateReadHeader(data []byte) error {
	if string(data[vectorHeaderMagicOffset:vectorHeaderVersionOffset]) != vectorMagic {
		return ErrCorruptFile
	}
	version := binary.LittleEndian.Uint16(data[vectorHeaderVersionOffset:vectorHeaderSizeOffset])
	if version != vectorVersion {
		return fmt.Errorf("%w: SVEC %d, supported %d", ErrUnsupportedVersion, version, vectorVersion)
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
func decodeVectorSpecAndCount(data []byte, size uint64, limits FileLimits) (Spec, int, error) {
	dimensions := int(binary.LittleEndian.Uint32(data[vectorHeaderDimensionsOffset:vectorHeaderMetricOffset]))
	count := uint64(binary.LittleEndian.Uint32(data[vectorHeaderCountOffset:vectorHeaderReservedPolicyOffset]))
	vectorBytes := binary.LittleEndian.Uint64(data[vectorHeaderVectorBytesOffset:vectorHeaderTailOffset])
	switch {
	case dimensions <= 0 || dimensions > limits.MaxDimensions:
		return Spec{}, 0, fmt.Errorf("%w: dimensions=%d (1..MaxDimensions=%d)", ErrLimitExceeded, dimensions, limits.MaxDimensions)
	case count > uint64(limits.MaxVectors):
		return Spec{}, 0, fmt.Errorf("%w: rows=%d, MaxVectors=%d", ErrLimitExceeded, count, limits.MaxVectors)
	case vectorBytes > limits.MaxVectorBytes:
		return Spec{}, 0, fmt.Errorf("%w: bytes=%d, MaxVectorBytes=%d", ErrLimitExceeded, vectorBytes, limits.MaxVectorBytes)
	}

	expectedComponents, ok := binio.CheckedMultiplyUint64(count, uint64(dimensions))
	if !ok || expectedComponents > uint64(math.MaxInt) {
		return Spec{}, 0, fmt.Errorf("%w: component count overflows for %d x %d", ErrLimitExceeded, count, dimensions)
	}
	expectedBytes, ok := binio.CheckedMultiplyUint64(expectedComponents, float32ByteSize)
	if !ok || expectedBytes > uint64(math.MaxInt) {
		return Spec{}, 0, fmt.Errorf("%w: byte count overflows for %d x %d", ErrLimitExceeded, count, dimensions)
	}
	if expectedBytes != vectorBytes {
		return Spec{}, 0, fmt.Errorf("%w: payload bytes=%d, expected %d", ErrCorruptFile, vectorBytes, expectedBytes)
	}
	expectedSize, ok := binio.CheckedAddUint64(FileOverhead, vectorBytes)
	if !ok {
		return Spec{}, 0, fmt.Errorf("%w: file size overflows for %d vector bytes", ErrLimitExceeded, vectorBytes)
	}
	if expectedSize != size {
		return Spec{}, 0, fmt.Errorf("%w: file bytes=%d, expected %d", ErrCorruptFile, size, expectedSize)
	}

	if data[vectorHeaderMetricOffset] != binio.VectorMetricCosine ||
		data[vectorHeaderNormalizationOffset] != binio.VectorNormalizationUnitLength {
		return Spec{}, 0, ErrCorruptFile
	}
	return Spec{dimensions: dimensions}, int(count), nil
}

func readFloat32Rows(ctx context.Context, reader io.Reader, header []byte, size uint64, limits FileLimits) (*Float32Matrix, error) {
	spec, vectorCount, err := decodeVectorSpecAndCount(header, size, limits)
	if err != nil {
		return nil, err
	}
	dimensions := spec.Dimensions()
	values := make([]float32, vectorCount*dimensions)
	const blockComponents = readBlockBytes / float32ByteSize
	block := make([]byte, min(len(values), blockComponents)*float32ByteSize)
	nextRow := 0
	for start := 0; start < len(values); {
		n := min(blockComponents, len(values)-start)
		if _, err := io.ReadFull(reader, block[:n*float32ByteSize]); err != nil {
			return nil, err
		}
		end := start + n
		decodeFloats(values[start:end], block)
		// A row can span blocks. Validate it exactly once, after its last component arrives.
		for completeRows := end / dimensions; nextRow < completeRows; nextRow++ {
			if err := contextcheck.PeriodicError(ctx, nextRow); err != nil {
				return nil, err
			}
			row := values[nextRow*dimensions : (nextRow+1)*dimensions]
			if err := validateStoredRow(spec, row); err != nil {
				return nil, fmt.Errorf("%w: row %d: %w", ErrCorruptFile, nextRow, err)
			}
		}
		start = end
	}
	return &Float32Matrix{spec: spec, values: values}, nil
}

func decodeFloats(dst []float32, data []byte) {
	data = data[:len(dst)*float32ByteSize]
	for i := range dst {
		dst[i] = math.Float32frombits(binary.LittleEndian.Uint32(data[i*float32ByteSize:]))
	}
}

// validateStoredRow checks a decoded vector without changing its components.
func validateStoredRow(spec Spec, value []float32) error {
	if len(value) != spec.Dimensions() {
		return fmt.Errorf("%w: got %d, want %d", ErrDimensionMismatch, len(value), spec.Dimensions())
	}
	var normSquared float64
	for i, component := range value {
		v := float64(component)
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return fmt.Errorf("%w at dimension %d", ErrNonFinite, i)
		}
		if math.Float32bits(component) == 1<<31 {
			return errors.New("vector: value contains negative zero")
		}
		normSquared += v * v
	}
	if math.Abs(normSquared-1) > 1e-4 {
		return errors.New("vector: value is not unit length")
	}
	return nil
}
