package vector

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"

	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
	"github.com/dariasmyr/fts-engine/v2/internal/format"
)

const (
	vectorMagic      = "SVEC"
	vectorVersion    = uint16(3)
	legacyVersion    = uint16(2)
	vectorHeaderSize = 40
	vectorFooterSize = 4
	float32ByteSize  = 4

	vectorHeaderMagicOffset          = 0
	vectorHeaderVersionOffset        = 4
	vectorHeaderSizeOffset           = 6
	vectorHeaderDimensionsOffset     = 8
	vectorHeaderMetricOffset         = 12
	vectorHeaderNormalizationOffset  = 13
	vectorHeaderReservedOffset       = 14
	vectorHeaderCountOffset          = 16
	vectorHeaderReservedPolicyOffset = 20
	vectorHeaderVectorBytesOffset    = 24
	vectorHeaderTailOffset           = 32

	// MatrixFileOverhead is the number of non-payload bytes in an SVEC v3 file.
	MatrixFileOverhead uint64 = vectorHeaderSize + vectorFooterSize
)

var (
	ErrCorruptMatrixFile            = errors.New("vector: corrupt matrix file")
	ErrUnsupportedMatrixFileVersion = errors.New("vector: unsupported matrix file version")
	ErrMatrixFileLimitExceeded      = errors.New("vector: matrix file limit exceeded")
)

// MatrixFileMetadata describes one encoded matrix file.
type MatrixFileMetadata struct {
	Size   uint64
	SHA256 [sha256.Size]byte
	CRC32  uint32
}

// MatrixFileLimits bounds resources used while decoding a matrix file.
type MatrixFileLimits struct {
	MaxVectorBytes uint64
	MaxDimensions  int
	MaxVectors     int
}

func (l MatrixFileLimits) validate() error {
	if l.MaxVectorBytes == 0 || l.MaxDimensions <= 0 || l.MaxVectors <= 0 {
		return ErrMatrixFileLimitExceeded
	}
	return nil
}

func matrixFileErrorf(category error, format string, args ...any) error {
	return fmt.Errorf("%w: %s", category, fmt.Sprintf(format, args...))
}

// MatrixFileSize returns the encoded SVEC v3 size for a matrix shape.
func MatrixFileSize(rows, dimensions int) (uint64, error) {
	if rows < 0 || dimensions <= 0 || uint64(rows) >= math.MaxUint32 || uint64(dimensions) > math.MaxUint32 {
		return 0, ErrMatrixFileLimitExceeded
	}
	components, ok := format.CheckedMultiplyUint64(uint64(rows), uint64(dimensions))
	if !ok {
		return 0, ErrMatrixFileLimitExceeded
	}
	vectorBytes, ok := format.CheckedMultiplyUint64(components, float32ByteSize)
	if !ok {
		return 0, ErrMatrixFileLimitExceeded
	}
	size, ok := format.CheckedAddUint64(MatrixFileOverhead, vectorBytes)
	if !ok {
		return 0, ErrMatrixFileLimitExceeded
	}
	return size, nil
}

// WriteMatrixFile writes one canonical SVEC matrix file and returns its identity.
func WriteMatrixFile(
	ctx context.Context,
	writer io.Writer,
	source *Matrix,
	limits MatrixFileLimits,
) (MatrixFileMetadata, error) {
	if ctx == nil {
		return MatrixFileMetadata{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return MatrixFileMetadata{}, err
	}
	if err := limits.validate(); err != nil {
		return MatrixFileMetadata{}, err
	}
	if writer == nil || source == nil {
		return MatrixFileMetadata{}, matrixFileErrorf(ErrCorruptMatrixFile, "matrix source is invalid")
	}
	spec := source.Spec()
	dimensions := spec.Dimensions()
	if dimensions <= 0 {
		return MatrixFileMetadata{}, matrixFileErrorf(ErrCorruptMatrixFile, "matrix source is invalid")
	}
	if dimensions > limits.MaxDimensions || source.Len() > limits.MaxVectors {
		return MatrixFileMetadata{}, ErrMatrixFileLimitExceeded
	}
	if uint64(dimensions) > math.MaxUint32 || uint64(source.Len()) >= math.MaxUint32 {
		return MatrixFileMetadata{}, ErrMatrixFileLimitExceeded
	}

	components, ok := format.CheckedMultiplyUint64(uint64(source.Len()), uint64(dimensions))
	if !ok || components > uint64(math.MaxInt) {
		return MatrixFileMetadata{}, ErrMatrixFileLimitExceeded
	}
	vectorBytes, ok := format.CheckedMultiplyUint64(components, float32ByteSize)
	if !ok || vectorBytes > limits.MaxVectorBytes {
		return MatrixFileMetadata{}, ErrMatrixFileLimitExceeded
	}

	header := make([]byte, vectorHeaderSize)
	copy(header[vectorHeaderMagicOffset:], vectorMagic)
	binary.LittleEndian.PutUint16(header[vectorHeaderVersionOffset:vectorHeaderSizeOffset], vectorVersion)
	binary.LittleEndian.PutUint16(header[vectorHeaderSizeOffset:vectorHeaderDimensionsOffset], vectorHeaderSize)
	binary.LittleEndian.PutUint32(header[vectorHeaderDimensionsOffset:vectorHeaderMetricOffset], uint32(dimensions))
	header[vectorHeaderMetricOffset] = byte(spec.Metric())
	header[vectorHeaderNormalizationOffset] = byte(spec.Normalization())
	binary.LittleEndian.PutUint32(header[vectorHeaderCountOffset:vectorHeaderReservedPolicyOffset], uint32(source.Len()))
	binary.LittleEndian.PutUint64(header[vectorHeaderVectorBytesOffset:vectorHeaderTailOffset], vectorBytes)

	crc := crc32.NewIEEE()
	identity := sha256.New()
	body := io.MultiWriter(writer, crc, identity)
	if err := format.WriteAll(body, header); err != nil {
		return MatrixFileMetadata{}, fmt.Errorf("vector: write matrix header: %w", err)
	}

	scratch := make([]float32, dimensions)
	rowBytes := dimensions * float32ByteSize
	encoded := make([]byte, rowBytes)
	for row := range source.Len() {
		if err := ctx.Err(); err != nil {
			return MatrixFileMetadata{}, err
		}
		if err := source.ReadInto(ctx, Ordinal(row), scratch); err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return MatrixFileMetadata{}, err
			}
			return MatrixFileMetadata{}, matrixFileErrorf(ErrCorruptMatrixFile, "matrix row %d cannot be read: %v", row, err)
		}
		for i, value := range scratch {
			binary.LittleEndian.PutUint32(encoded[i*float32ByteSize:(i+1)*float32ByteSize], math.Float32bits(value))
		}
		if err := format.WriteAll(body, encoded); err != nil {
			return MatrixFileMetadata{}, fmt.Errorf("vector: write matrix values: %w", err)
		}
	}

	checksum := crc.Sum32()
	var footer [vectorFooterSize]byte
	binary.LittleEndian.PutUint32(footer[:], checksum)
	if err := format.WriteAll(io.MultiWriter(writer, identity), footer[:]); err != nil {
		return MatrixFileMetadata{}, fmt.Errorf("vector: write matrix checksum: %w", err)
	}

	totalSize, ok := format.CheckedAddUint64(MatrixFileOverhead, vectorBytes)
	if !ok {
		return MatrixFileMetadata{}, ErrMatrixFileLimitExceeded
	}
	metadata := MatrixFileMetadata{Size: totalSize, CRC32: checksum}
	copy(metadata.SHA256[:], identity.Sum(nil))
	return metadata, nil
}

// DecodeMatrixFile validates and decodes one complete SVEC matrix file. It
// accepts legacy v2 files while new writes always use v3.
func DecodeMatrixFile(ctx context.Context, data []byte, limits MatrixFileLimits) (*Matrix, MatrixFileMetadata, error) {
	if ctx == nil {
		return nil, MatrixFileMetadata{}, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, MatrixFileMetadata{}, err
	}
	if err := limits.validate(); err != nil {
		return nil, MatrixFileMetadata{}, err
	}
	if len(data) < vectorHeaderSize+vectorFooterSize || string(data[vectorHeaderMagicOffset:vectorHeaderVersionOffset]) != vectorMagic {
		return nil, MatrixFileMetadata{}, ErrCorruptMatrixFile
	}
	version := binary.LittleEndian.Uint16(data[vectorHeaderVersionOffset:vectorHeaderSizeOffset])
	if version != vectorVersion && version != legacyVersion {
		return nil, MatrixFileMetadata{}, ErrUnsupportedMatrixFileVersion
	}
	if binary.LittleEndian.Uint16(data[vectorHeaderSizeOffset:vectorHeaderDimensionsOffset]) != vectorHeaderSize ||
		data[vectorHeaderReservedOffset] != 0 || data[vectorHeaderReservedOffset+1] != 0 ||
		binary.LittleEndian.Uint64(data[vectorHeaderTailOffset:vectorHeaderSize]) != 0 {
		return nil, MatrixFileMetadata{}, ErrCorruptMatrixFile
	}
	// Version 2 stored a search-policy maxK in this field. It never affected
	// matrix decoding or allocation, so compatibility requires only its original
	// structural non-zero invariant. Version 3 reserves the field as zero.
	legacyMaxK := binary.LittleEndian.Uint32(data[vectorHeaderReservedPolicyOffset:vectorHeaderVectorBytesOffset])
	if (version == vectorVersion && legacyMaxK != 0) || (version == legacyVersion && legacyMaxK == 0) {
		return nil, MatrixFileMetadata{}, ErrCorruptMatrixFile
	}

	body := data[:len(data)-vectorFooterSize]
	footer := data[len(data)-vectorFooterSize:]
	checksum := binary.LittleEndian.Uint32(footer)
	actualChecksum, identity, err := vectorFileHashes(ctx, body, footer)
	if err != nil {
		return nil, MatrixFileMetadata{}, err
	}
	if actualChecksum != checksum {
		return nil, MatrixFileMetadata{}, ErrCorruptMatrixFile
	}

	dimensions := int(binary.LittleEndian.Uint32(data[vectorHeaderDimensionsOffset:vectorHeaderMetricOffset]))
	metric := Metric(data[vectorHeaderMetricOffset])
	normalization := Normalization(data[vectorHeaderNormalizationOffset])
	count := uint64(binary.LittleEndian.Uint32(data[vectorHeaderCountOffset:vectorHeaderReservedPolicyOffset]))
	vectorBytes := binary.LittleEndian.Uint64(data[vectorHeaderVectorBytesOffset:vectorHeaderTailOffset])
	if dimensions <= 0 || dimensions > limits.MaxDimensions ||
		count > uint64(limits.MaxVectors) ||
		vectorBytes > limits.MaxVectorBytes {
		return nil, MatrixFileMetadata{}, ErrMatrixFileLimitExceeded
	}

	expectedComponents, ok := format.CheckedMultiplyUint64(count, uint64(dimensions))
	if !ok || expectedComponents > uint64(math.MaxInt) {
		return nil, MatrixFileMetadata{}, ErrMatrixFileLimitExceeded
	}
	expectedBytes, ok := format.CheckedMultiplyUint64(expectedComponents, float32ByteSize)
	if !ok {
		return nil, MatrixFileMetadata{}, ErrMatrixFileLimitExceeded
	}
	if expectedBytes != vectorBytes {
		return nil, MatrixFileMetadata{}, ErrCorruptMatrixFile
	}
	expectedSize, ok := format.CheckedAddUint64(MatrixFileOverhead, vectorBytes)
	if !ok {
		return nil, MatrixFileMetadata{}, ErrMatrixFileLimitExceeded
	}
	if expectedSize != uint64(len(data)) {
		return nil, MatrixFileMetadata{}, ErrCorruptMatrixFile
	}

	spec, err := NewSpec(dimensions, metric)
	if err != nil || spec.Normalization() != normalization {
		return nil, MatrixFileMetadata{}, ErrCorruptMatrixFile
	}

	builder, err := NewMatrixBuilder(dimensions, metric, int(count))
	if err != nil {
		return nil, MatrixFileMetadata{}, ErrCorruptMatrixFile
	}
	row := make([]float32, dimensions)
	payload := data[vectorHeaderSize : len(data)-vectorFooterSize]
	for rowIndex := range int(count) {
		if err := contextcheck.PeriodicError(ctx, rowIndex); err != nil {
			return nil, MatrixFileMetadata{}, err
		}
		componentOffset := rowIndex * dimensions
		for component := range dimensions {
			i := componentOffset + component
			bits := binary.LittleEndian.Uint32(payload[i*float32ByteSize : (i+1)*float32ByteSize])
			row[component] = math.Float32frombits(bits)
		}
		if err := builder.AddCanonical(row); err != nil {
			return nil, MatrixFileMetadata{}, matrixFileErrorf(ErrCorruptMatrixFile, "matrix row %d is invalid: %v", rowIndex, err)
		}
	}
	store, err := builder.Build()
	if err != nil {
		return nil, MatrixFileMetadata{}, matrixFileErrorf(ErrCorruptMatrixFile, "matrix is invalid: %v", err)
	}

	metadata := MatrixFileMetadata{
		Size: uint64(len(data)), SHA256: identity, CRC32: checksum,
	}
	if err := ctx.Err(); err != nil {
		return nil, MatrixFileMetadata{}, err
	}
	return store, metadata, nil
}

func vectorFileHashes(ctx context.Context, body, footer []byte) (uint32, [sha256.Size]byte, error) {
	const chunkSize = 64 << 10

	crc := crc32.NewIEEE()
	identity := sha256.New()
	for offset := 0; offset < len(body); offset += chunkSize {
		if err := ctx.Err(); err != nil {
			return 0, [sha256.Size]byte{}, err
		}
		end := min(offset+chunkSize, len(body))
		_, _ = crc.Write(body[offset:end])
		_, _ = identity.Write(body[offset:end])
	}
	if err := ctx.Err(); err != nil {
		return 0, [sha256.Size]byte{}, err
	}
	_, _ = identity.Write(footer)
	var digest [sha256.Size]byte
	copy(digest[:], identity.Sum(nil))
	return crc.Sum32(), digest, ctx.Err()
}
