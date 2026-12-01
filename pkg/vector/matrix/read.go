package matrix

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"math"

	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
	"github.com/dariasmyr/fts-engine/v2/internal/format"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// Decode validates and decodes one complete SVEC matrix file. It
// accepts legacy v2 files while new writes always use v3.
func Decode(ctx context.Context, data []byte, limits FileLimits) (*Matrix, FileMetadata, error) {
	return Read(ctx, bytes.NewReader(data), uint64(len(data)), limits)
}

// 32 rows at 768 dimensions. Larger blocks saved less than 0.6% in corpus
// Load measurements relative to this size and increase per-segment scratch.
const matrixReadBlockBytes = 96 << 10

// Read decodes one complete SVEC file from a reader positioned at its start.
// Size is the complete, independently known length including the CRC footer.
// The reader must reach EOF at that length. Read does not close it.
func Read(ctx context.Context, reader io.Reader, size uint64, limits FileLimits) (*Matrix, FileMetadata, error) {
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
		return nil, FileMetadata{}, ErrCorruptMatrixFile
	}
	frame := format.NewReadFrame(ctx, reader, size)
	var header [vectorHeaderSize]byte
	_, headerErr := io.ReadFull(frame, header[:])
	if headerErr == nil {
		headerErr = validateReadHeader(header[:])
	}
	var store *Matrix
	var decodeErr error
	if headerErr == nil {
		store, decodeErr = readMatrix(ctx, frame, header[:], size, limits)
	}
	ref, checksum, err := frame.Finish()
	if err == format.ErrReadSize {
		return nil, FileMetadata{}, ErrCorruptMatrixFile
	}
	if err != nil && err != format.ErrChecksum {
		return nil, FileMetadata{}, err
	}
	if headerErr != nil {
		return nil, FileMetadata{}, headerErr
	}
	if err == format.ErrChecksum {
		return nil, FileMetadata{}, ErrCorruptMatrixFile
	}
	if decodeErr != nil {
		return nil, FileMetadata{}, decodeErr
	}
	return store, FileMetadata{Size: ref.Size, SHA256: ref.SHA256, CRC32: checksum}, nil
}

func validateReadHeader(data []byte) error {
	if string(data[vectorHeaderMagicOffset:vectorHeaderVersionOffset]) != vectorMagic {
		return ErrCorruptMatrixFile
	}
	version := binary.LittleEndian.Uint16(data[vectorHeaderVersionOffset:vectorHeaderSizeOffset])
	if version != vectorVersion && version != legacyVersion {
		return ErrUnsupportedMatrixFileVersion
	}
	if binary.LittleEndian.Uint16(data[vectorHeaderSizeOffset:vectorHeaderDimensionsOffset]) != vectorHeaderSize ||
		data[vectorHeaderReservedOffset] != 0 || data[vectorHeaderReservedOffset+1] != 0 ||
		binary.LittleEndian.Uint64(data[vectorHeaderTailOffset:vectorHeaderSize]) != 0 {
		return ErrCorruptMatrixFile
	}
	// Version 2 stored a search-policy maxK in this field. It never affected
	// matrix decoding or allocation, so compatibility requires only its original
	// structural non-zero invariant. Version 3 reserves the field as zero.
	legacyMaxK := binary.LittleEndian.Uint32(data[vectorHeaderReservedPolicyOffset:vectorHeaderVectorBytesOffset])
	if (version == vectorVersion && legacyMaxK != 0) || (version == legacyVersion && legacyMaxK == 0) {
		return ErrCorruptMatrixFile
	}
	return nil
}

func readMatrix(ctx context.Context, reader io.Reader, data []byte, size uint64, limits FileLimits) (*Matrix, error) {
	dimensions := int(binary.LittleEndian.Uint32(data[vectorHeaderDimensionsOffset:vectorHeaderMetricOffset]))
	metric := vector.Metric(data[vectorHeaderMetricOffset])
	normalization := vector.Normalization(data[vectorHeaderNormalizationOffset])
	count := uint64(binary.LittleEndian.Uint32(data[vectorHeaderCountOffset:vectorHeaderReservedPolicyOffset]))
	vectorBytes := binary.LittleEndian.Uint64(data[vectorHeaderVectorBytesOffset:vectorHeaderTailOffset])
	if dimensions <= 0 || dimensions > limits.MaxDimensions ||
		count > uint64(limits.MaxVectors) ||
		vectorBytes > limits.MaxVectorBytes {
		return nil, ErrMatrixFileLimitExceeded
	}

	expectedComponents, ok := format.CheckedMultiplyUint64(count, uint64(dimensions))
	if !ok || expectedComponents > uint64(math.MaxInt) {
		return nil, ErrMatrixFileLimitExceeded
	}
	expectedBytes, ok := format.CheckedMultiplyUint64(expectedComponents, float32ByteSize)
	if !ok || expectedBytes > uint64(math.MaxInt) {
		return nil, ErrMatrixFileLimitExceeded
	}
	if expectedBytes != vectorBytes {
		return nil, ErrCorruptMatrixFile
	}
	expectedSize, ok := format.CheckedAddUint64(FileOverhead, vectorBytes)
	if !ok {
		return nil, ErrMatrixFileLimitExceeded
	}
	if expectedSize != size {
		return nil, ErrCorruptMatrixFile
	}

	spec, err := vector.NewSpec(dimensions, metric)
	if err != nil || spec.Normalization() != normalization {
		return nil, ErrCorruptMatrixFile
	}

	builder, err := NewBuilder(dimensions, metric, int(count))
	if err != nil {
		return nil, ErrCorruptMatrixFile
	}
	if count != 0 {
		if err := readMatrixRows(ctx, reader, builder, int(count), dimensions); err != nil {
			return nil, err
		}
	}
	store, err := builder.Build()
	if err != nil {
		return nil, matrixFileErrorf(ErrCorruptMatrixFile, "matrix is invalid: %v", err)
	}
	return store, nil
}

func readMatrixRows(ctx context.Context, reader io.Reader, builder *Builder, count, dimensions int) error {
	rowBytes := dimensions * float32ByteSize
	batchRows := min(count, matrixReadBlockBytes/rowBytes)
	if batchRows == 0 {
		// A wide row is itself larger than the scratch budget. Decode it
		// into unpublished builder storage and apply the same validation.
		return readWideRows(reader, builder, count)
	}
	block := make([]byte, batchRows*rowBytes)
	row := make([]float32, dimensions)
	for start := 0; start < count; {
		n := min(batchRows, count-start)
		if _, err := io.ReadFull(reader, block[:n*rowBytes]); err != nil {
			return err
		}
		for i := range n {
			if err := contextcheck.PeriodicError(ctx, start+i); err != nil {
				return err
			}
			decodeFloats(row, block[i*rowBytes:(i+1)*rowBytes])
			if err := builder.AddCanonical(row); err != nil {
				return matrixFileErrorf(ErrCorruptMatrixFile, "matrix row %d is invalid: %v", start+i, err)
			}
		}
		start += n
	}
	return nil
}

func readWideRows(reader io.Reader, builder *Builder, count int) error {
	block := make([]byte, matrixReadBlockBytes)
	for i := range count {
		row := builder.appendRow()
		for start := 0; start < len(row); {
			n := min(len(block)/float32ByteSize, len(row)-start)
			if _, err := io.ReadFull(reader, block[:n*float32ByteSize]); err != nil {
				return err
			}
			decodeFloats(row[start:start+n], block)
			start += n
		}
		if err := copyCanonical(builder.spec, row, row); err != nil {
			return matrixFileErrorf(ErrCorruptMatrixFile, "matrix row %d is invalid: %v", i, err)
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
