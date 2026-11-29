package matrix

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"hash/crc32"
	"math"

	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
	"github.com/dariasmyr/fts-engine/v2/internal/format"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// DecodeMatrixFile validates and decodes one complete SVEC matrix file. It
// accepts legacy v2 files while new writes always use v3.
func DecodeMatrixFile(ctx context.Context, data []byte, limits MatrixFileLimits) (*Matrix, MatrixFileMetadata, error) {
	if ctx == nil {
		return nil, MatrixFileMetadata{}, vector.ErrNilContext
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
	metric := vector.Metric(data[vectorHeaderMetricOffset])
	normalization := vector.Normalization(data[vectorHeaderNormalizationOffset])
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

	spec, err := vector.NewSpec(dimensions, metric)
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
