package matrix

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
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

	crc := crc32.NewIEEE()
	identity := sha256.New()
	body := io.MultiWriter(writer, crc, identity)
	if err := format.WriteAll(body, header); err != nil {
		return FileMetadata{}, fmt.Errorf("vector: write matrix header: %w", err)
	}

	scratch := make([]float32, dimensions)
	rowBytes := dimensions * float32ByteSize
	encoded := make([]byte, rowBytes)
	for row := range source.Len() {
		if err := ctx.Err(); err != nil {
			return FileMetadata{}, err
		}
		if err := source.ReadInto(ctx, vector.Ordinal(row), scratch); err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return FileMetadata{}, err
			}
			return FileMetadata{}, matrixFileErrorf(ErrCorruptMatrixFile, "matrix row %d cannot be read: %v", row, err)
		}
		for i, value := range scratch {
			binary.LittleEndian.PutUint32(encoded[i*float32ByteSize:(i+1)*float32ByteSize], math.Float32bits(value))
		}
		if err := format.WriteAll(body, encoded); err != nil {
			return FileMetadata{}, fmt.Errorf("vector: write matrix values: %w", err)
		}
	}

	checksum := crc.Sum32()
	var footer [vectorFooterSize]byte
	binary.LittleEndian.PutUint32(footer[:], checksum)
	if err := format.WriteAll(io.MultiWriter(writer, identity), footer[:]); err != nil {
		return FileMetadata{}, fmt.Errorf("vector: write matrix checksum: %w", err)
	}

	totalSize, ok := format.CheckedAddUint64(FileOverhead, vectorBytes)
	if !ok {
		return FileMetadata{}, ErrMatrixFileLimitExceeded
	}
	metadata := FileMetadata{Size: totalSize, CRC32: checksum}
	copy(metadata.SHA256[:], identity.Sum(nil))
	// Writes always use v3. Retain a decoded v2 identity separately.
	if source.encodedFile.Load() == nil {
		ref := &format.FileRef{Size: metadata.Size, SHA256: metadata.SHA256}
		if source.decodedFile != *ref {
			source.encodedFile.CompareAndSwap(nil, ref)
		}
	}
	return metadata, nil
}
