package vector

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
)

// Write writes one canonical SVEC vector file and returns its identity.
func Write(
	ctx context.Context,
	writer io.Writer,
	source *Float32Matrix,
	limits FileLimits,
) (FileMetadata, error) {
	body, err := startSVEC(ctx, writer, source.Spec().Dimensions(), source.Len(), limits)
	if err != nil {
		return FileMetadata{}, err
	}
	// Components need not be split at row boundaries: SVEC stores the same
	// contiguous row-major order as Float32Matrix. Only encoded bytes leave the store.
	const blockComponents = (64 << 10) / float32ByteSize
	values := source.values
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
			return FileMetadata{}, fmt.Errorf("vector: write vector values: %w", err)
		}
		values = values[n:]
	}

	ref, checksum, err := body.Finish()
	if err != nil {
		return FileMetadata{}, fmt.Errorf("vector: write SVEC checksum: %w", err)
	}

	return FileMetadata{FileRef: ref, CRC32: checksum}, nil
}

func startSVEC(ctx context.Context, writer io.Writer, dimensions, rows int, limits FileLimits) (*binio.WriteFrame, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := limits.validate(); err != nil {
		return nil, err
	}
	if writer == nil || dimensions <= 0 {
		return nil, fmt.Errorf("%w: vector source is invalid", ErrCorruptFile)
	}
	if dimensions > limits.MaxDimensions {
		return nil, fmt.Errorf("%w: dimensions=%d, MaxDimensions=%d", ErrLimitExceeded, dimensions, limits.MaxDimensions)
	}
	if rows > limits.MaxVectors {
		return nil, fmt.Errorf("%w: rows=%d, MaxVectors=%d", ErrLimitExceeded, rows, limits.MaxVectors)
	}
	size, err := FileSize(rows, dimensions)
	if err != nil {
		return nil, err
	}
	vectorBytes := size - FileOverhead
	if vectorBytes > limits.MaxVectorBytes {
		return nil, fmt.Errorf("%w: bytes=%d, MaxVectorBytes=%d", ErrLimitExceeded, vectorBytes, limits.MaxVectorBytes)
	}

	header := make([]byte, vectorHeaderSize)
	copy(header[vectorHeaderMagicOffset:], vectorMagic)
	binary.LittleEndian.PutUint16(header[vectorHeaderVersionOffset:vectorHeaderSizeOffset], vectorVersion)
	binary.LittleEndian.PutUint16(header[vectorHeaderSizeOffset:vectorHeaderDimensionsOffset], vectorHeaderSize)
	binary.LittleEndian.PutUint32(header[vectorHeaderDimensionsOffset:vectorHeaderMetricOffset], uint32(dimensions))
	header[vectorHeaderMetricOffset] = binio.VectorMetricCosine
	header[vectorHeaderNormalizationOffset] = binio.VectorNormalizationUnitLength
	binary.LittleEndian.PutUint32(header[vectorHeaderCountOffset:vectorHeaderReservedPolicyOffset], uint32(rows))
	binary.LittleEndian.PutUint64(header[vectorHeaderVectorBytesOffset:vectorHeaderTailOffset], vectorBytes)

	body := binio.NewWriteFrame(writer)
	if _, err := body.Write(header); err != nil {
		return nil, fmt.Errorf("vector: write SVEC header: %w", err)
	}

	return body, nil
}
