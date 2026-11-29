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

	// FileOverhead is the number of non-payload bytes in an SVEC v3 file.
	FileOverhead uint64 = vectorHeaderSize + vectorFooterSize
)

var (
	ErrCorruptMatrixFile            = errors.New("vector: corrupt matrix file")
	ErrUnsupportedMatrixFileVersion = errors.New("vector: unsupported matrix file version")
	ErrMatrixFileLimitExceeded      = errors.New("vector: matrix file limit exceeded")
)

// FileMetadata describes one encoded matrix file.
type FileMetadata struct {
	Size   uint64
	SHA256 [sha256.Size]byte
	CRC32  uint32
}

// MatchesMatrixFile reports whether a successful decode or encode has already
// established this file identity for m. A miss does not imply different vectors.
func (m *Matrix) MatchesMatrixFile(size uint64, sha [sha256.Size]byte) bool {
	if m == nil || size == 0 {
		return false
	}
	want := format.FileRef{Size: size, SHA256: sha}
	if m.decodedFile == want {
		return true
	}
	encoded := m.encodedFile.Load()
	return encoded != nil && *encoded == want
}

// FileLimits bounds resources used while encoding or decoding a matrix file.
type FileLimits struct {
	MaxVectorBytes uint64
	MaxDimensions  int
	MaxVectors     int
}

func (l FileLimits) validate() error {
	if l.MaxVectorBytes == 0 || l.MaxDimensions <= 0 || l.MaxVectors <= 0 {
		return ErrMatrixFileLimitExceeded
	}
	return nil
}

func matrixFileErrorf(category error, format string, args ...any) error {
	return fmt.Errorf("%w: %s", category, fmt.Sprintf(format, args...))
}

// FileSize returns the encoded SVEC v3 size for a matrix shape.
func FileSize(rows, dimensions int) (uint64, error) {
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
	size, ok := format.CheckedAddUint64(FileOverhead, vectorBytes)
	if !ok {
		return 0, ErrMatrixFileLimitExceeded
	}
	return size, nil
}
