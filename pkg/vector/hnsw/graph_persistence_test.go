package hnsw

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"testing/iotest"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw/internal/graphcodec"
)

const (
	graphV2GoldenFile   = "graph_v2.golden"
	graphV2GoldenSHA256 = "ee5e0365085d03eca43bedefc2146de9ebc60a4f9e20ed6dca6f1f32d1f102ac"
)

func TestGraphFileV2Compatibility(t *testing.T) {
	t.Parallel()

	vectors, vectorRef, config, limits := graphV2GoldenDependencies(t)
	wantBytes, err := os.ReadFile(filepath.Join("testdata", graphV2GoldenFile))
	if err != nil {
		t.Fatal(err)
	}

	index, openedMetadata, err := DecodeGraph(t.Context(), wantBytes, vectors, vectorRef, limits, config)
	if err != nil {
		t.Fatal(err)
	}
	var encoded bytes.Buffer
	writtenMetadata, err := index.WriteGraph(t.Context(), &encoded, vectorRef)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(encoded.Bytes(), wantBytes) {
		t.Fatal("encoded graph v2 differs from the golden file")
	}
	if writtenMetadata.Size != 172 {
		t.Fatalf("encoded size = %d, want 172", writtenMetadata.Size)
	}
	if writtenMetadata.CRC32 != 0xa0e394e6 {
		t.Fatalf("encoded CRC32 = %08x, want a0e394e6", writtenMetadata.CRC32)
	}
	if got := hex.EncodeToString(writtenMetadata.SHA256[:]); got != graphV2GoldenSHA256 {
		t.Fatalf("encoded SHA256 = %s, want %s", got, graphV2GoldenSHA256)
	}
	if got := writtenMetadata.SHA256; got != sha256.Sum256(wantBytes) {
		t.Fatalf("metadata SHA256 = %x, content SHA256 = %x", got, sha256.Sum256(wantBytes))
	}

	wantGraph := graphV2GoldenRecord(vectorRef)
	decoded, decodedMetadata, err := graphcodec.ReadFrom(t.Context(), bytes.NewReader(wantBytes), uint64(len(wantBytes)), graphcodec.Limits{
		MaxGraphBytes: limits.MaxGraphBytes,
		MaxVectors:    uint64(limits.MaxVectors),
		MaxLinks:      limits.MaxLinks,
		MaxDimensions: uint64(limits.MaxDimensions),
		MaxLevel:      maxPersistedHNSWLevel,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(decoded, wantGraph) {
		t.Fatalf("decoded graph = %+v, want %+v", decoded, wantGraph)
	}
	if decodedMetadata.FileRef != binio.FileRef(writtenMetadata.FileRef) || decodedMetadata.CRC32 != writtenMetadata.CRC32 {
		t.Fatalf("decoded metadata = %+v, want %+v", decodedMetadata, writtenMetadata)
	}
	if openedMetadata != writtenMetadata {
		t.Fatalf("opened metadata = %+v, want %+v", openedMetadata, writtenMetadata)
	}
}

func TestPackGraphPreservesCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	vectors, _, config, _ := graphV2GoldenDependencies(t)
	_, err := packGraph(ctx, vectors.Spec(), config.Build.info(), mutableGraph{})
	if !errors.Is(err, context.Canceled) || errors.Is(err, errInvalidGraph) {
		t.Fatalf("packGraph: %v", err)
	}
}

func TestReadGraphRejectsCallerConfigWithoutReportingCorruption(t *testing.T) {
	vectors, binding, config, limits := graphV2GoldenDependencies(t)
	data, err := os.ReadFile(filepath.Join("testdata", graphV2GoldenFile))
	if err != nil {
		t.Fatal(err)
	}
	invalidSearch, differentSeed := config, config
	invalidSearch.Search.VisitLimit = 0
	differentSeed.Build.Seed++
	for name, cfg := range map[string]Config{"invalid search defaults": invalidSearch, "different seed": differentSeed} {
		t.Run(name, func(t *testing.T) {
			_, _, err := DecodeGraph(t.Context(), data, vectors, binding, limits, cfg)
			if !errors.Is(err, ErrInvalidConfig) || errors.Is(err, ErrCorruptGraph) {
				t.Fatalf("DecodeGraph: %v", err)
			}
		})
	}
}

func TestReadGraphExactSizeAndIntegrity(t *testing.T) {
	t.Parallel()
	vectors, binding, config, limits := graphV2GoldenDependencies(t)
	data, err := os.ReadFile(filepath.Join("testdata", graphV2GoldenFile))
	if err != nil {
		t.Fatal(err)
	}
	size := uint64(len(data))
	read := func(data []byte, limits DecodeLimits) (GraphMetadata, error) {
		_, metadata, err := ReadGraph(t.Context(), iotest.OneByteReader(bytes.NewReader(data)), size, vectors, binding, limits, config)
		return metadata, err
	}
	if metadata, err := read(data, limits); err != nil || metadata.SHA256 != sha256.Sum256(data) {
		t.Fatalf("ReadGraph() = %+v, %v", metadata, err)
	}
	for _, bad := range [][]byte{data[:len(data)-1], append(slices.Clone(data), 0)} {
		if _, err := read(bad, limits); !errors.Is(err, ErrCorruptGraph) {
			t.Fatalf("wrong stream length: %v", err)
		}
	}
	tight := limits
	tight.MaxVectors = 1
	if _, err := read(data, tight); !errors.Is(err, ErrGraphLimitExceeded) {
		t.Fatalf("tight vector limit: %v", err)
	}
	broken := slices.Clone(data)
	broken[len(broken)-1] ^= 1
	if _, err := read(broken, tight); !errors.Is(err, ErrCorruptGraph) {
		t.Fatalf("CRC should take priority over vector count limit: %v", err)
	}
	binary.LittleEndian.PutUint16(broken[4:6], 0xffff)
	if _, err := read(broken, tight); !errors.Is(err, ErrUnsupportedGraphVersion) {
		t.Fatalf("version should take priority over CRC: %v", err)
	}
	footer := len(data) - 4
	for _, offset := range []int{12, 13} { // Metric and normalization wire IDs.
		broken = slices.Clone(data)
		broken[offset] = 0xff
		binary.LittleEndian.PutUint32(broken[footer:], binio.CRC32(broken[:footer]))
		if _, err := read(broken, limits); !errors.Is(err, ErrCorruptGraph) {
			t.Fatalf("unsupported ID at offset %d: %v", offset, err)
		}
	}
	broken = slices.Clone(data)
	// The first level-zero offset follows the header and padded levels.
	start := 128 + ((vectors.Len() + 3) &^ 3)
	binary.LittleEndian.PutUint32(broken[start:], 1)
	binary.LittleEndian.PutUint32(broken[footer:], binio.CRC32(broken[:footer]))
	if _, err := read(broken, limits); !errors.Is(err, ErrCorruptGraph) {
		t.Fatalf("valid CRC with invalid topology: %v", err)
	}
}

func TestReadGraphPreservesContextErrorDuringRestore(t *testing.T) {
	vectors, binding, config, limits := graphV2GoldenDependencies(t)
	data, err := os.ReadFile(filepath.Join("testdata", graphV2GoldenFile))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "canceled", err: context.Canceled},
		{name: "deadline exceeded", err: context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := &graphRestoreContext{Context: t.Context(), reader: bytes.NewReader(data), remaining: 2, err: tc.err}
			if _, _, err := ReadGraph(ctx, ctx, uint64(len(data)), vectors, binding, limits, config); !errors.Is(err, tc.err) || errors.Is(err, ErrCorruptGraph) {
				t.Fatalf("ReadGraph() error = %v, want %v without corruption", err, tc.err)
			}
		})
	}
}

type graphRestoreContext struct {
	context.Context
	reader    *bytes.Reader
	eof       bool
	remaining int
	err       error
}

func (ctx *graphRestoreContext) Err() error {
	if !ctx.eof {
		return ctx.Context.Err()
	}
	// Allow the EOF read and frame completion to check context successfully.
	// The next check is in restore, after the wire frame has been verified.
	if ctx.remaining == 0 {
		return ctx.err
	}
	ctx.remaining--
	return ctx.Context.Err()
}

func (ctx *graphRestoreContext) Read(p []byte) (int, error) {
	n, err := ctx.reader.Read(p)
	ctx.eof = err == io.EOF
	return n, err
}

func TestGraphFileRoundTrip(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	spec, err := vector.NewSpec(2)
	if err != nil {
		t.Fatal(err)
	}
	vectors, err := vector.NewFloat32Matrix(spec, [][]float32{{0, 1}, {1, 1}, {3, 1}, {10, 1}})
	if err != nil {
		t.Fatal(err)
	}
	config := Config{
		Build:  BuildConfig{MaxNeighbors: 2, EfConstruction: 4, Seed: 7},
		Search: SearchConfig{EfSearch: 4, VisitLimit: 4},
	}
	index, err := Build(ctx, vectors, config)
	if err != nil {
		t.Fatal(err)
	}
	want, err := index.Search(ctx, []float32{1.1, 1}, 4, QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}

	vectorRef := FileRef{Size: 64, SHA256: sha256.Sum256([]byte("vectors"))}
	var encoded bytes.Buffer
	metadata, err := index.WriteGraph(ctx, &encoded, vectorRef)
	if err != nil {
		t.Fatal(err)
	}
	encodedSize, err := GraphFileSize(index.Stats())
	if err != nil {
		t.Fatal(err)
	}
	if encodedSize != metadata.Size {
		t.Fatalf("GraphFileSize() = %d, want %d", encodedSize, metadata.Size)
	}
	limits := DecodeLimits{
		MaxGraphBytes:  1 << 20,
		MaxVectorBytes: 1 << 20,
		MaxVectors:     16,
		MaxLinks:       1024,
		MaxDimensions:  16,
	}
	restored, decodedMetadata, err := DecodeGraph(ctx, encoded.Bytes(), vectors, vectorRef, limits, config)
	if err != nil {
		t.Fatal(err)
	}
	if decodedMetadata != metadata {
		t.Fatalf("decoded metadata = %+v, want %+v", decodedMetadata, metadata)
	}
	wrongBinding := vectorRef
	wrongBinding.SHA256[0] ^= 1
	if _, _, err := DecodeGraph(ctx, encoded.Bytes(), vectors, wrongBinding, limits, config); !errors.Is(err, ErrCorruptGraph) {
		t.Fatalf("DecodeGraph() with wrong vector binding = %v, want ErrCorruptGraph", err)
	}
	got, err := restored.Search(ctx, []float32{1.1, 1}, 4, QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("restored search = %+v, want %+v", got, want)
	}
}

func graphV2GoldenDependencies(t *testing.T) (*vector.Float32Matrix, FileRef, Config, DecodeLimits) {
	t.Helper()

	spec, err := vector.NewSpec(2)

	if err != nil {
		t.Fatal(err)
	}

	vectors, err := vector.NewFloat32Matrix(spec, [][]float32{{1, 0}, {0, 1}})
	if err != nil {
		t.Fatal(err)
	}
	return vectors,
		FileRef{Size: 32, SHA256: sha256.Sum256([]byte("hnsw graph v2 vectors"))},
		Config{
			Build:  BuildConfig{MaxNeighbors: 2, EfConstruction: 4, Seed: 7},
			Search: SearchConfig{EfSearch: 2, VisitLimit: 2},
		},
		DecodeLimits{
			MaxGraphBytes:  1 << 20,
			MaxVectorBytes: 1 << 20,
			MaxVectors:     16,
			MaxLinks:       1024,
			MaxDimensions:  16,
		}
}

func graphV2GoldenRecord(vectorRef FileRef) graphcodec.Record {
	return graphcodec.Record{
		Dimensions: 2,
		HasEntry:   true,
		Entry:      0,
		MaxLevel:   0,
		Build: graphcodec.BuildInfo{
			BuildVersion:          1,
			LevelGeneratorVersion: 1,
			MaxNeighbors:          2,
			LevelZeroMaxNeighbors: 4,
			EfConstruction:        4,
			Seed:                  7,
		},
		Vectors:          binio.FileRef(vectorRef),
		Levels:           []uint8{0, 0},
		Level0Offsets:    []uint32{0, 1, 2},
		Level0Links:      []uint32{1, 0},
		UpperNodeOffsets: []uint32{0, 0, 0},
		UpperLinkOffsets: []uint32{0},
		UpperLinks:       []uint32{},
	}
}
