package matrix

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math"

	"github.com/dariasmyr/fts-engine/v2/internal/format"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// Write writes one canonical SVEC matrix file and returns its identity.
func Write(
	ctx context.Context,
	writer io.Writer,
	source *Matrix,
	limits FileLimits,
) (FileMetadata, error) {
	if ctx == nil {
		return FileMetadata{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return FileMetadata{}, err
	}
	if err := limits.validate(); err != nil {
		return FileMetadata{}, err
	}
	if writer == nil || source == nil {
		return FileMetadata{}, matrixFileErrorf(ErrCorruptMatrixFile, "matrix source is invalid")
	}
	spec := source.Spec()
	dimensions := spec.Dimensions()
	if dimensions <= 0 {
		return FileMetadata{}, matrixFileErrorf(ErrCorruptMatrixFile, "matrix source is invalid")
	}
	if dimensions > limits.MaxDimensions || source.Len() > limits.MaxVectors {
		return FileMetadata{}, ErrMatrixFileLimitExceeded
	}
	if uint64(dimensions) > math.MaxUint32 || uint64(source.Len()) >= math.MaxUint32 {
		return FileMetadata{}, ErrMatrixFileLimitExceeded
	}

	components, ok := format.CheckedMultiplyUint64(uint64(source.Len()), uint64(dimensions))
	if !ok || components > uint64(math.MaxInt) {
		return FileMetadata{}, ErrMatrixFileLimitExceeded
	}
	vectorBytes, ok := format.CheckedMultiplyUint64(components, float32ByteSize)
	if !ok || vectorBytes > limits.MaxVectorBytes {
		return FileMetadata{}, ErrMatrixFileLimitExceeded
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

	body := format.NewCRCWriter(writer)
	if _, err := body.Write(header); err != nil {
		return FileMetadata{}, fmt.Errorf("vector: write matrix header: %w", err)
	}

	// Components need not be split at row boundaries: SVEC stores the same
	// contiguous row-major order as Matrix. Only encoded bytes leave Matrix.
	const blockComponents = (64 << 10) / float32ByteSize
	values := source.values[:int(components)]
	encoded := make([]byte, 0, min(len(values), blockComponents)*float32ByteSize)
	for len(values) != 0 {
		if err := ctx.Err(); err != nil {
			return FileMetadata{}, err
		}
		n := min(len(values), blockComponents)
		encoded = encoded[:0]
		for _, value := range values[:n] {
			encoded = binary.LittleEndian.AppendUint32(encoded, math.Float32bits(value))
		}
		if _, err := body.Write(encoded); err != nil {
			return FileMetadata{}, fmt.Errorf("vector: write matrix values: %w", err)
		}
		values = values[n:]
	}

	ref, checksum, err := body.Finish()
	if err != nil {
		return FileMetadata{}, fmt.Errorf("vector: write matrix checksum: %w", err)
	}

	totalSize, ok := format.CheckedAddUint64(FileOverhead, vectorBytes)
	if !ok {
		return FileMetadata{}, ErrMatrixFileLimitExceeded
	}
	return FileMetadata{Size: totalSize, SHA256: ref.SHA256, CRC32: checksum}, nil
}
