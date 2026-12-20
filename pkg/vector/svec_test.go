package vector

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
)

func TestVectorFileRoundTrip(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		dimensions int
		rows       [][]float32
	}{
		{name: "empty", dimensions: 2},
		{name: "normalized rows", dimensions: 2, rows: [][]float32{{1, -2}, {3.5, 4}}},
		{name: "cosine canonical", dimensions: 2, rows: [][]float32{{1, 0}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			source := testDense(t, test.dimensions, test.rows)
			data, metadata := encodeTestDense(t, source)
			decoded, decodedMetadata, err := decodeTestFile(t.Context(), data, testVectorFileLimits(source))
			if err != nil {
				t.Fatal(err)
			}
			if decodedMetadata != metadata || decoded.Spec() != source.Spec() || decoded.Len() != source.Len() {
				t.Fatalf("decoded metadata/spec/len = %+v/%+v/%d", decodedMetadata, decoded.Spec(), decoded.Len())
			}
			for row := range source.Len() {
				want := make([]float32, source.Spec().Dimensions())
				if err := source.ReadInto(t.Context(), Ordinal(row), want); err != nil {
					t.Fatal(err)
				}
				got := make([]float32, decoded.Spec().Dimensions())
				if err := decoded.ReadInto(t.Context(), Ordinal(row), got); err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(got, want) {
					t.Fatalf("row %d = %v, want %v", row, got, want)
				}
			}
		})
	}
}

func TestReadMatrixInt8(t *testing.T) {
	for _, rows := range [][][]float32{nil, {{1, .5, -.5}, {0, 1, -2}}} {
		exact := testDense(t, 3, rows)
		data, meta := encodeTestDense(t, exact)
		limits := testVectorFileLimits(exact)
		got, ref, err := ReadMatrix(t.Context(), bytes.NewReader(data), uint64(len(data)), limits, Int8)
		if err != nil {
			t.Fatal(err)
		}
		want, err := NewInt8Matrix(exact.Spec(), rows)
		if err != nil {
			t.Fatal(err)
		}
		if meta != ref || got.Spec() != want.Spec() || !slices.Equal(got.(*Int8Matrix).components, want.components) || !slices.Equal(got.(*Int8Matrix).invNorms, want.invNorms) {
			t.Fatal("streaming changed file identity or quantization")
		}
		data[len(data)-1] ^= 1
		got, _, err = ReadMatrix(t.Context(), bytes.NewReader(data), uint64(len(data)), limits, Int8)
		if !errors.Is(err, ErrCorruptFile) || got != nil {
			t.Fatalf("corrupt frame returned matrix=%v, err=%v", got, err)
		}
	}
}

func TestVectorFileLayoutIsReproducibleAndPolicyIndependent(t *testing.T) {
	t.Parallel()

	source := testDense(t, 2, [][]float32{{1, 0}, {0, 1}, {-1, 0}, {0, -1}})
	first, _ := encodeTestDense(t, source)
	second, _ := encodeTestDense(t, source)
	const wantSize = 76
	const wantHash = "3f3c3e703ed503af78b4979ec24d04af3a91b5442db3585a846a153cbb5d06b4"
	if len(first) != wantSize {
		t.Fatalf("vector file size = %d, want %d", len(first), wantSize)
	}
	if !bytes.Equal(first, second) {
		t.Fatal("identical matrices produced different files")
	}
	if got := fmt.Sprintf("%x", sha256.Sum256(first)); got != wantHash {
		t.Fatalf("vector file SHA-256 = %s, want %s", got, wantHash)
	}
	if version := binary.LittleEndian.Uint16(first[vectorHeaderVersionOffset:vectorHeaderSizeOffset]); version != vectorVersion {
		t.Fatalf("SVEC version = %d, want %d", version, vectorVersion)
	}
	if policy := binary.LittleEndian.Uint32(first[vectorHeaderReservedPolicyOffset:vectorHeaderVectorBytesOffset]); policy != 0 {
		t.Fatalf("reserved policy field = %d, want zero", policy)
	}
}

func TestDecodeVectorFileRejectsV2(t *testing.T) {
	t.Parallel()

	source := testDense(t, 2, [][]float32{{1, 2}, {3, 4}})
	v3, _ := encodeTestDense(t, source)
	v2 := append([]byte(nil), v3...)
	binary.LittleEndian.PutUint16(v2[vectorHeaderVersionOffset:vectorHeaderSizeOffset], 2)
	binary.LittleEndian.PutUint32(v2[vectorHeaderReservedPolicyOffset:vectorHeaderVectorBytesOffset], 128)
	rewriteVectorFileChecksum(v2)

	if _, _, err := decodeTestFile(t.Context(), v2, testVectorFileLimits(source)); !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("SVEC v2 error = %v, want ErrUnsupportedVersion", err)
	}
}

func TestDecodeVectorFileRejectsMalformedData(t *testing.T) {
	t.Parallel()

	source := testDense(t, 2, [][]float32{{1, 2}})
	valid, _ := encodeTestDense(t, source)
	tests := []struct {
		name    string
		data    func() []byte
		limits  func(FileLimits) FileLimits
		wantErr error
	}{
		{name: "short", data: func() []byte { return []byte("SVEC") }, wantErr: ErrCorruptFile},
		{name: "unsupported metric", data: func() []byte {
			data := slices.Clone(valid)
			data[vectorHeaderMetricOffset] = 99
			rewriteVectorFileChecksum(data)
			return data
		}, wantErr: ErrCorruptFile},
		{name: "cosine without unit normalization", data: func() []byte {
			data := slices.Clone(valid)
			data[vectorHeaderNormalizationOffset] = 0
			rewriteVectorFileChecksum(data)
			return data
		}, wantErr: ErrCorruptFile},
		{name: "unsupported version", data: func() []byte {
			data := append([]byte(nil), valid...)
			binary.LittleEndian.PutUint16(data[vectorHeaderVersionOffset:vectorHeaderSizeOffset], 99)
			return data
		}, wantErr: ErrUnsupportedVersion},
		{name: "checksum", data: func() []byte {
			data := append([]byte(nil), valid...)
			data[vectorHeaderSize] ^= 1
			return data
		}, wantErr: ErrCorruptFile},
		{name: "v3 policy field", data: func() []byte {
			data := append([]byte(nil), valid...)
			binary.LittleEndian.PutUint32(data[vectorHeaderReservedPolicyOffset:vectorHeaderVectorBytesOffset], 1)
			rewriteVectorFileChecksum(data)
			return data
		}, wantErr: ErrCorruptFile},
		{name: "vector byte limit", data: func() []byte { return valid }, limits: func(l FileLimits) FileLimits {
			l.MaxVectorBytes--
			return l
		}, wantErr: ErrLimitExceeded},
		{name: "non-canonical float", data: func() []byte {
			data := append([]byte(nil), valid...)
			binary.LittleEndian.PutUint32(data[vectorHeaderSize:], math.Float32bits(float32(math.NaN())))
			rewriteVectorFileChecksum(data)
			return data
		}, wantErr: ErrCorruptFile},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			limits := testVectorFileLimits(source)
			if test.limits != nil {
				limits = test.limits(limits)
			}
			if _, _, err := decodeTestFile(t.Context(), test.data(), limits); !errors.Is(err, test.wantErr) {
				t.Fatalf("decodeTestFile() error = %v, want %v", err, test.wantErr)
			}
			data := test.data()
			if _, _, err := Read(t.Context(), iotest.OneByteReader(bytes.NewReader(data)), uint64(len(data)), limits); !errors.Is(err, test.wantErr) {
				t.Fatalf("Read() error = %v, want %v", err, test.wantErr)
			}
		})
	}
}

func TestReadVectorFileExactLengthAndIntegrityPriority(t *testing.T) {
	t.Parallel()
	source := testDense(t, 2, [][]float32{{1, 2}})
	valid, meta := encodeTestDense(t, source)
	limits := testVectorFileLimits(source)
	read := func(data []byte, limits FileLimits) (*Float32Matrix, FileMetadata, error) {
		return Read(t.Context(), iotest.OneByteReader(bytes.NewReader(data)), meta.Size, limits)
	}
	if got, info, err := read(valid, limits); err != nil || info != meta || !slices.Equal(got.values, source.values) {
		t.Fatalf("Read() = %v, %+v, %v", got, info, err)
	}
	for _, n := range []int{1, vectorHeaderSize, len(valid) - 1} {
		if _, _, err := read(valid[:n], limits); !errors.Is(err, ErrCorruptFile) {
			t.Fatalf("truncated at %d: unexpected error %v", n, err)
		}
	}
	if _, _, err := read(append(slices.Clone(valid), 0), limits); !errors.Is(err, ErrCorruptFile) {
		t.Fatalf("tail: unexpected error %v", err)
	}
	limits.MaxVectorBytes--
	badCRC := slices.Clone(valid)
	badCRC[len(badCRC)-1] ^= 1
	if _, _, err := read(badCRC, limits); !errors.Is(err, ErrCorruptFile) || errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("CRC should take priority over limits: %v", err)
	}
	binary.LittleEndian.PutUint16(badCRC[vectorHeaderVersionOffset:], vectorVersion+1)
	if _, _, err := read(badCRC, limits); !errors.Is(err, ErrUnsupportedVersion) || errors.Is(err, ErrCorruptFile) {
		t.Fatalf("version should take priority over CRC: %v", err)
	}
	if _, _, err := read(append(badCRC, 0), limits); !errors.Is(err, ErrCorruptFile) || errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("trailing byte should take priority over version: %v", err)
	}
}

func TestReadRejectsNoncanonicalCosineVector(t *testing.T) {
	source := testDense(t, 2, [][]float32{{1, 0}})
	valid, meta := encodeTestDense(t, source)
	for _, component := range []float32{2, math.Float32frombits(1 << 31), float32(math.Inf(1))} {
		data := slices.Clone(valid)
		binary.LittleEndian.PutUint32(data[vectorHeaderSize+float32ByteSize:], math.Float32bits(component))
		rewriteVectorFileChecksum(data)
		got, _, err := Read(t.Context(), bytes.NewReader(data), meta.Size, testVectorFileLimits(source))
		if got != nil || !errors.Is(err, ErrCorruptFile) {
			t.Fatalf("Read([1, %v]) = (%v, %v), want no store and ErrCorruptFile", component, got, err)
		}
	}
}

func TestReadVectorFileWideRow(t *testing.T) {
	t.Parallel()
	dim := (768<<10)/float32ByteSize + 1
	row := make([]float32, dim)
	row[dim-1] = 1
	source := testDense(t, dim, [][]float32{row})
	data, metadata := encodeTestDense(t, source)
	got, gotMeta, err := Read(t.Context(), bytes.NewReader(data), metadata.Size, testVectorFileLimits(source))
	if err != nil || gotMeta != metadata || !slices.Equal(got.values, row) {
		t.Fatalf("wide row did not round trip: %+v, %v", gotMeta, err)
	}
}

func TestReadRejectsCorruptRowSpanningBlocks(t *testing.T) {
	const dimensions = readBlockBytes/float32ByteSize/2 + 1
	row := make([]float32, dimensions)
	row[0] = 1
	source := testDense(t, dimensions, [][]float32{row, row})
	data, meta := encodeTestDense(t, source)
	// The second row starts in the first block but ends in the second.
	lastComponent := len(data) - vectorFooterSize - float32ByteSize
	binary.LittleEndian.PutUint32(data[lastComponent:], math.Float32bits(1))
	rewriteVectorFileChecksum(data)
	if got, _, err := Read(t.Context(), bytes.NewReader(data), meta.Size, testVectorFileLimits(source)); got != nil || !errors.Is(err, ErrCorruptFile) {
		t.Fatalf("accepted non-unit row: matrix=%v, error=%v", got, err)
	}
}

func TestWriteVectorFileRejectsInvalidInputAndShortWrites(t *testing.T) {
	t.Parallel()

	dense := testDense(t, 2, [][]float32{{1, 2}})
	limits := testVectorFileLimits(dense)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	tests := []struct {
		name    string
		ctx     context.Context
		writer  io.Writer
		dense   *Float32Matrix
		wantErr error
	}{
		{name: "nil context", writer: io.Discard, dense: dense, wantErr: ErrNilContext},
		{name: "canceled", ctx: ctx, writer: io.Discard, dense: dense, wantErr: context.Canceled},
		{name: "nil writer", ctx: t.Context(), dense: dense, wantErr: ErrCorruptFile},
		{name: "nil vector storage", ctx: t.Context(), writer: io.Discard, wantErr: ErrCorruptFile},
		{name: "short writer", ctx: t.Context(), writer: zeroWriter{}, dense: dense, wantErr: io.ErrShortWrite},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := Write(test.ctx, test.writer, test.dense, limits); !errors.Is(err, test.wantErr) {
				t.Fatalf("Write() error = %v, want %v", err, test.wantErr)
			}
		})
	}
}

func TestWriteVectorFileBlocksPreserveBitsAndCancel(t *testing.T) {
	t.Parallel()
	const dimensions, rows = 768, 257 // Blocks cut through rows; the last block is partial.
	vectors := make([][]float32, rows)
	for i := range vectors {
		row := make([]float32, dimensions)
		row[0] = 1
		for j := 1; j < dimensions; j++ {
			row[j] = math.Float32frombits(uint32(i*dimensions+j) | 0x80000000) // negative subnormals
		}
		vectors[i] = row
	}
	source := testDense(t, dimensions, vectors)
	data, ref := encodeTestDense(t, source)
	body := data[:len(data)-vectorFooterSize]
	for i, value := range source.values {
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
	writer := writerFunc(func(p []byte) (int, error) {
		written += len(p)
		if written > vectorHeaderSize {
			cancel()
		}
		return len(p), nil
	})
	if ref, err := Write(ctx, writer, source, testVectorFileLimits(source)); !errors.Is(err, context.Canceled) || ref != (FileMetadata{}) {
		t.Fatalf("canceled Write = %+v, %v", ref, err)
	}
	if written <= vectorHeaderSize || written >= len(body) {
		t.Fatalf("cancellation did not stop the partial body: %d / %d", written, len(body))
	}
}

type writerFunc func([]byte) (int, error)

func (write writerFunc) Write(p []byte) (int, error) { return write(p) }

func TestVectorFileSize(t *testing.T) {
	t.Parallel()

	if got, err := FileSize(4, 2); err != nil || got != 76 {
		t.Fatalf("FileSize(4, 2) = %d, %v; want 76, nil", got, err)
	}
	if _, err := FileSize(-1, 2); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("FileSize(-1, 2) error = %v, want ErrLimitExceeded", err)
	}
}

func TestDecodeVectorFileCancellation(t *testing.T) {
	rows := make([][]float32, 1024)
	row := make([]float32, 64)
	row[0] = 1
	for i := range rows {
		rows[i] = row
	}
	source := testDense(t, len(row), rows)
	data, _ := encodeTestDense(t, source)
	limits := testVectorFileLimits(source)

	t.Run("nil context", func(t *testing.T) {
		if _, _, err := decodeTestFile(nil, data, limits); !errors.Is(err, ErrNilContext) {
			t.Fatalf("Decode error = %v, want ErrNilContext", err)
		}
	})
	t.Run("pre-canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, _, err := decodeTestFile(ctx, data, limits); !errors.Is(err, context.Canceled) {
			t.Fatalf("Decode error = %v, want context.Canceled", err)
		}
	})
	t.Run("during decode", func(t *testing.T) {
		ctx := newCancelAfterChecksContext(8)
		if _, _, err := decodeTestFile(ctx, data, limits); !errors.Is(err, context.Canceled) {
			t.Fatalf("Decode error = %v, want context.Canceled", err)
		}
	})
}

func testDense(t testing.TB, dimensions int, rows [][]float32) *Float32Matrix {
	t.Helper()
	spec, err := NewSpec(dimensions)
	if err != nil {
		t.Fatal(err)
	}
	dense, err := NewFloat32Matrix(spec, rows)
	if err != nil {
		t.Fatal(err)
	}
	return dense
}

func encodeTestDense(t testing.TB, dense *Float32Matrix) ([]byte, FileMetadata) {
	t.Helper()
	var output bytes.Buffer
	metadata, err := Write(context.Background(), &output, dense, testVectorFileLimits(dense))
	if err != nil {
		t.Fatal(err)
	}
	return output.Bytes(), metadata
}

func testVectorFileLimits(dense *Float32Matrix) FileLimits {
	return FileLimits{
		MaxDimensions: dense.Spec().Dimensions(), MaxVectors: max(1, dense.Len()),
		MaxVectorBytes: max(1, uint64(dense.Len()*dense.Spec().Dimensions()*float32ByteSize)),
	}
}

func rewriteVectorFileChecksum(data []byte) {
	body := data[:len(data)-vectorFooterSize]
	binary.LittleEndian.PutUint32(data[len(body):], crc32.ChecksumIEEE(body))
}

type zeroWriter struct{}

func (zeroWriter) Write([]byte) (int, error) { return 0, nil }

type cancelAfterChecksContext struct {
	remaining int
	done      chan struct{}
	canceled  bool
}

func newCancelAfterChecksContext(checks int) *cancelAfterChecksContext {
	return &cancelAfterChecksContext{remaining: checks, done: make(chan struct{})}
}

func (c *cancelAfterChecksContext) Deadline() (time.Time, bool) { return time.Time{}, false }
func (c *cancelAfterChecksContext) Done() <-chan struct{}       { return c.done }
func (c *cancelAfterChecksContext) Value(any) any               { return nil }
func (c *cancelAfterChecksContext) Err() error {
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

func decodeTestFile(ctx context.Context, data []byte, limits FileLimits) (*Float32Matrix, FileMetadata, error) {
	return Read(ctx, bytes.NewReader(data), uint64(len(data)), limits)
}
