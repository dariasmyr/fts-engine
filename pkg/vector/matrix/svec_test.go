package matrix

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"slices"
	"testing"
	"testing/iotest"
	"time"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func TestMatrixFileRoundTrip(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		metric     vector.Metric
		dimensions int
		rows       [][]float32
	}{
		{name: "empty L2", metric: vector.MetricL2Squared, dimensions: 2},
		{name: "L2", metric: vector.MetricL2Squared, dimensions: 2, rows: [][]float32{{1, -2}, {3.5, 4}}},
		{name: "cosine canonical", metric: vector.MetricCosine, dimensions: 2, rows: [][]float32{{1, 0}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			source := testMatrix(t, test.dimensions, test.metric, test.rows)
			data, metadata := encodeTestMatrix(t, source)
			decoded, decodedMetadata, err := Decode(t.Context(), data, testMatrixLimits(source))
			if err != nil {
				t.Fatal(err)
			}
			if decodedMetadata != metadata || decoded.Spec() != source.Spec() || decoded.Len() != source.Len() {
				t.Fatalf("decoded metadata/spec/len = %+v/%+v/%d", decodedMetadata, decoded.Spec(), decoded.Len())
			}
			for row := range source.Len() {
				want := make([]float32, source.Spec().Dimensions())
				if err := source.ReadInto(t.Context(), vector.Ordinal(row), want); err != nil {
					t.Fatal(err)
				}
				got := make([]float32, decoded.Spec().Dimensions())
				if err := decoded.ReadInto(t.Context(), vector.Ordinal(row), got); err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(got, want) {
					t.Fatalf("row %d = %v, want %v", row, got, want)
				}
			}
		})
	}
}

func TestMatrixFileLayoutIsReproducibleAndPolicyIndependent(t *testing.T) {
	t.Parallel()

	source := testMatrix(t, 2, vector.MetricL2Squared, [][]float32{{0, 0}, {0, 0}, {0, 0}, {0, 0}})
	first, _ := encodeTestMatrix(t, source)
	second, _ := encodeTestMatrix(t, source)
	const wantSize = 76
	const wantHash = "6027eeed8c01eb858abe76184bdb72ba2cd18562fa79e72f1ea2d547f1f36c1b"
	if len(first) != wantSize {
		t.Fatalf("matrix file size = %d, want %d", len(first), wantSize)
	}
	if !bytes.Equal(first, second) {
		t.Fatal("identical matrices produced different files")
	}
	if got := fmt.Sprintf("%x", sha256.Sum256(first)); got != wantHash {
		t.Fatalf("matrix file SHA-256 = %s, want %s", got, wantHash)
	}
	if version := binary.LittleEndian.Uint16(first[vectorHeaderVersionOffset:vectorHeaderSizeOffset]); version != vectorVersion {
		t.Fatalf("matrix version = %d, want %d", version, vectorVersion)
	}
	if policy := binary.LittleEndian.Uint32(first[vectorHeaderReservedPolicyOffset:vectorHeaderVectorBytesOffset]); policy != 0 {
		t.Fatalf("reserved policy field = %d, want zero", policy)
	}
}

func TestDecodeMatrixFileReadsLegacyV2(t *testing.T) {
	t.Parallel()

	source := testMatrix(t, 2, vector.MetricL2Squared, [][]float32{{1, 2}, {3, 4}})
	v3, _ := encodeTestMatrix(t, source)
	v2 := append([]byte(nil), v3...)
	binary.LittleEndian.PutUint16(v2[vectorHeaderVersionOffset:vectorHeaderSizeOffset], legacyVersion)
	binary.LittleEndian.PutUint32(v2[vectorHeaderReservedPolicyOffset:vectorHeaderVectorBytesOffset], 128)
	rewriteMatrixChecksum(v2)

	decoded, metadata, err := Decode(t.Context(), v2, testMatrixLimits(source))
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Len() != source.Len() || metadata.SHA256 != sha256.Sum256(v2) {
		t.Fatalf("legacy decode = len %d metadata %+v", decoded.Len(), metadata)
	}
	reencoded, _ := encodeTestMatrix(t, decoded)
	if !bytes.Equal(reencoded, v3) {
		t.Fatal("legacy v2 data did not re-encode as the canonical v3 file")
	}
	if _, _, err := Decode(t.Context(), withLegacyMaxK(v2, 0), testMatrixLimits(source)); !errors.Is(err, ErrCorruptMatrixFile) {
		t.Fatalf("zero legacy maxK error = %v, want ErrCorruptMatrixFile", err)
	}
}

func TestDecodeMatrixFileRejectsMalformedData(t *testing.T) {
	t.Parallel()

	source := testMatrix(t, 2, vector.MetricL2Squared, [][]float32{{1, 2}})
	valid, _ := encodeTestMatrix(t, source)
	tests := []struct {
		name    string
		data    func() []byte
		limits  func(FileLimits) FileLimits
		wantErr error
	}{
		{name: "short", data: func() []byte { return []byte("SVEC") }, wantErr: ErrCorruptMatrixFile},
		{name: "unsupported version", data: func() []byte {
			data := append([]byte(nil), valid...)
			binary.LittleEndian.PutUint16(data[vectorHeaderVersionOffset:vectorHeaderSizeOffset], 99)
			return data
		}, wantErr: ErrUnsupportedMatrixFileVersion},
		{name: "checksum", data: func() []byte {
			data := append([]byte(nil), valid...)
			data[vectorHeaderSize] ^= 1
			return data
		}, wantErr: ErrCorruptMatrixFile},
		{name: "v3 policy field", data: func() []byte {
			data := append([]byte(nil), valid...)
			binary.LittleEndian.PutUint32(data[vectorHeaderReservedPolicyOffset:vectorHeaderVectorBytesOffset], 1)
			rewriteMatrixChecksum(data)
			return data
		}, wantErr: ErrCorruptMatrixFile},
		{name: "vector byte limit", data: func() []byte { return valid }, limits: func(l FileLimits) FileLimits {
			l.MaxVectorBytes--
			return l
		}, wantErr: ErrMatrixFileLimitExceeded},
		{name: "non-canonical float", data: func() []byte {
			data := append([]byte(nil), valid...)
			binary.LittleEndian.PutUint32(data[vectorHeaderSize:], math.Float32bits(float32(math.NaN())))
			rewriteMatrixChecksum(data)
			return data
		}, wantErr: ErrCorruptMatrixFile},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			limits := testMatrixLimits(source)
			if test.limits != nil {
				limits = test.limits(limits)
			}
			if _, _, err := Decode(t.Context(), test.data(), limits); !errors.Is(err, test.wantErr) {
				t.Fatalf("Decode() error = %v, want %v", err, test.wantErr)
			}
			data := test.data()
			if _, _, err := Read(t.Context(), iotest.OneByteReader(bytes.NewReader(data)), uint64(len(data)), limits); !errors.Is(err, test.wantErr) {
				t.Fatalf("Read() error = %v, want %v", err, test.wantErr)
			}
		})
	}
}

func TestReadMatrixFileExactLengthAndIntegrityPriority(t *testing.T) {
	t.Parallel()
	source := testMatrix(t, 2, vector.MetricL2Squared, [][]float32{{1, 2}})
	valid, meta := encodeTestMatrix(t, source)
	limits := testMatrixLimits(source)
	read := func(data []byte, limits FileLimits) (*Matrix, FileMetadata, error) {
		return Read(t.Context(), iotest.OneByteReader(bytes.NewReader(data)), meta.Size, limits)
	}
	if got, info, err := read(valid, limits); err != nil || info != meta || !slices.Equal(got.values, source.values) {
		t.Fatalf("Read() = %v, %+v, %v", got, info, err)
	}
	for _, n := range []int{1, vectorHeaderSize, len(valid) - 1} {
		if _, _, err := read(valid[:n], limits); !errors.Is(err, ErrCorruptMatrixFile) {
			t.Fatalf("truncated at %d: unexpected error %v", n, err)
		}
	}
	if _, _, err := read(append(slices.Clone(valid), 0), limits); !errors.Is(err, ErrCorruptMatrixFile) {
		t.Fatalf("tail: unexpected error %v", err)
	}
	limits.MaxVectorBytes--
	badCRC := slices.Clone(valid)
	badCRC[len(badCRC)-1] ^= 1
	if _, _, err := read(badCRC, limits); err != ErrCorruptMatrixFile {
		t.Fatalf("CRC should take priority over limits: %v", err)
	}
}

func TestReadMatrixFileWideRow(t *testing.T) {
	t.Parallel()
	dim := (768<<10)/float32ByteSize + 1
	row := make([]float32, dim)
	row[dim-1] = 7
	source := testMatrix(t, dim, vector.MetricL2Squared, [][]float32{row})
	data, metadata := encodeTestMatrix(t, source)
	got, gotMeta, err := Read(t.Context(), bytes.NewReader(data), metadata.Size, testMatrixLimits(source))
	if err != nil || gotMeta != metadata || !slices.Equal(got.values, row) {
		t.Fatalf("wide row did not round trip: %+v, %v", gotMeta, err)
	}
}

func TestWriteMatrixFileRejectsInvalidInputAndShortWrites(t *testing.T) {
	t.Parallel()

	matrix := testMatrix(t, 2, vector.MetricL2Squared, [][]float32{{1, 2}})
	limits := testMatrixLimits(matrix)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	tests := []struct {
		name    string
		ctx     context.Context
		writer  io.Writer
		matrix  *Matrix
		wantErr error
	}{
		{name: "nil context", writer: io.Discard, matrix: matrix, wantErr: vector.ErrNilContext},
		{name: "canceled", ctx: ctx, writer: io.Discard, matrix: matrix, wantErr: context.Canceled},
		{name: "nil writer", ctx: t.Context(), matrix: matrix, wantErr: ErrCorruptMatrixFile},
		{name: "nil matrix", ctx: t.Context(), writer: io.Discard, wantErr: ErrCorruptMatrixFile},
		{name: "short writer", ctx: t.Context(), writer: zeroWriter{}, matrix: matrix, wantErr: io.ErrShortWrite},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := Write(test.ctx, test.writer, test.matrix, limits); !errors.Is(err, test.wantErr) {
				t.Fatalf("Write() error = %v, want %v", err, test.wantErr)
			}
		})
	}
}

func TestWriteMatrixFileBlocksPreserveBitsAndCancel(t *testing.T) {
	t.Parallel()
	const dimensions, rows = 768, 257 // Blocks cut through rows; the last block is partial.
	spec, err := vector.NewSpec(dimensions, vector.MetricL2Squared)
	if err != nil {
		t.Fatal(err)
	}
	values := make([]float32, dimensions*rows)
	for i := range values {
		values[i] = math.Float32frombits(uint32(i) | 0x80000000) // includes -0 and subnormals
	}
	source := newMatrix(spec, values)
	data, ref := encodeTestMatrix(t, source)
	body := data[:len(data)-vectorFooterSize]
	for i, value := range values {
		if got := binary.LittleEndian.Uint32(body[vectorHeaderSize+4*i:]); got != math.Float32bits(value) {
			t.Fatalf("component %d: bits = %08x, want %08x", i, got, math.Float32bits(value))
		}
	}
	if ref.Size != uint64(len(data)) || ref.SHA256 != sha256.Sum256(data) || ref.CRC32 != crc32.ChecksumIEEE(body) {
		t.Fatalf("incorrect file identity: %+v", ref)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var written int
	writer := matrixWriterFunc(func(p []byte) (int, error) {
		written += len(p)
		if written > vectorHeaderSize {
			cancel()
		}
		return len(p), nil
	})
	if ref, err := Write(ctx, writer, source, testMatrixLimits(source)); !errors.Is(err, context.Canceled) || ref != (FileMetadata{}) {
		t.Fatalf("canceled Write = %+v, %v", ref, err)
	}
	if written <= vectorHeaderSize || written >= len(body) {
		t.Fatalf("cancellation did not stop the partial body: %d / %d", written, len(body))
	}
}

type matrixWriterFunc func([]byte) (int, error)

func (write matrixWriterFunc) Write(p []byte) (int, error) { return write(p) }

func TestMatrixFileSize(t *testing.T) {
	t.Parallel()

	if got, err := FileSize(4, 2); err != nil || got != 76 {
		t.Fatalf("FileSize(4, 2) = %d, %v; want 76, nil", got, err)
	}
	if _, err := FileSize(-1, 2); !errors.Is(err, ErrMatrixFileLimitExceeded) {
		t.Fatalf("FileSize(-1, 2) error = %v, want ErrMatrixFileLimitExceeded", err)
	}
}

func TestDecodeMatrixFileCancellation(t *testing.T) {
	source := testMatrix(t, 64, vector.MetricL2Squared, make([][]float32, 1024))
	data, _ := encodeTestMatrix(t, source)
	limits := testMatrixLimits(source)

	t.Run("nil context", func(t *testing.T) {
		if _, _, err := Decode(nil, data, limits); !errors.Is(err, vector.ErrNilContext) {
			t.Fatalf("Decode error = %v, want ErrNilContext", err)
		}
	})
	t.Run("pre-canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, _, err := Decode(ctx, data, limits); !errors.Is(err, context.Canceled) {
			t.Fatalf("Decode error = %v, want context.Canceled", err)
		}
	})
	t.Run("during decode", func(t *testing.T) {
		ctx := newMatrixCancelAfterChecksContext(8)
		if _, _, err := Decode(ctx, data, limits); !errors.Is(err, context.Canceled) {
			t.Fatalf("Decode error = %v, want context.Canceled", err)
		}
	})
}

func testMatrix(t testing.TB, dimensions int, metric vector.Metric, rows [][]float32) *Matrix {
	t.Helper()
	builder, err := NewBuilder(dimensions, metric, len(rows))
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range rows {
		if row == nil {
			row = make([]float32, dimensions)
		}
		if err := builder.AddCanonical(row); err != nil {
			t.Fatal(err)
		}
	}
	matrix, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}
	return matrix
}

func encodeTestMatrix(t testing.TB, matrix *Matrix) ([]byte, FileMetadata) {
	t.Helper()
	var output bytes.Buffer
	metadata, err := Write(context.Background(), &output, matrix, testMatrixLimits(matrix))
	if err != nil {
		t.Fatal(err)
	}
	return output.Bytes(), metadata
}

func testMatrixLimits(matrix *Matrix) FileLimits {
	return FileLimits{
		MaxDimensions: matrix.Spec().Dimensions(), MaxVectors: max(1, matrix.Len()),
		MaxVectorBytes: max(1, uint64(matrix.Len()*matrix.Spec().Dimensions()*float32ByteSize)),
	}
}

func rewriteMatrixChecksum(data []byte) {
	body := data[:len(data)-vectorFooterSize]
	binary.LittleEndian.PutUint32(data[len(body):], crc32.ChecksumIEEE(body))
}

func withLegacyMaxK(data []byte, maxK uint32) []byte {
	clone := append([]byte(nil), data...)
	binary.LittleEndian.PutUint32(clone[vectorHeaderReservedPolicyOffset:vectorHeaderVectorBytesOffset], maxK)
	rewriteMatrixChecksum(clone)
	return clone
}

type zeroWriter struct{}

func (zeroWriter) Write([]byte) (int, error) { return 0, nil }

type matrixCancelAfterChecksContext struct {
	remaining int
	done      chan struct{}
	canceled  bool
}

func newMatrixCancelAfterChecksContext(checks int) *matrixCancelAfterChecksContext {
	return &matrixCancelAfterChecksContext{remaining: checks, done: make(chan struct{})}
}

func (c *matrixCancelAfterChecksContext) Deadline() (time.Time, bool) { return time.Time{}, false }
func (c *matrixCancelAfterChecksContext) Done() <-chan struct{}       { return c.done }
func (c *matrixCancelAfterChecksContext) Value(any) any               { return nil }
func (c *matrixCancelAfterChecksContext) Err() error {
	if c.canceled {
		return context.Canceled
	}
	c.remaining--
	if c.remaining == 0 {
		c.canceled = true
		close(c.done)
		return context.Canceled
	}
	return nil
}
