package matrix

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"math"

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
