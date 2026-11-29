package hnsw

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/internal/format"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw/internal/graph"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/matrix"
)

const (
	graphV2GoldenFile   = "graph_v2.golden"
	graphV2GoldenSHA256 = "df40152c1cb11cfaa79246c39cff05eb2ba913fca2325d89b53d9f1721a7c113"
)

func TestGraphFileV2Compatibility(t *testing.T) {
	t.Parallel()

	vectors, vectorRef, config, limits := graphV2GoldenDependencies(t)
	wantBytes, err := os.ReadFile(filepath.Join("testdata", graphV2GoldenFile))
	if err != nil {
		t.Fatal(err)
	}

	index, openedMetadata, err := ReadGraph(t.Context(), wantBytes, vectors, vectorRef, limits, config)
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
	if writtenMetadata.CRC32 != 0x6ddbe63a {
		t.Fatalf("encoded CRC32 = %08x, want 6ddbe63a", writtenMetadata.CRC32)
	}
	if got := hex.EncodeToString(writtenMetadata.SHA256[:]); got != graphV2GoldenSHA256 {
		t.Fatalf("encoded SHA256 = %s, want %s", got, graphV2GoldenSHA256)
	}
	if got := writtenMetadata.SHA256; got != sha256.Sum256(wantBytes) {
		t.Fatalf("metadata SHA256 = %x, content SHA256 = %x", got, sha256.Sum256(wantBytes))
	}

	wantGraph := graphV2GoldenRecord(vectorRef)
	decoded, decodedMetadata, err := graph.Read(t.Context(), wantBytes, graph.Limits{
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
	if decodedMetadata.FileRef != format.FileRef(writtenMetadata.GraphBinding) || decodedMetadata.CRC32 != writtenMetadata.CRC32 {
		t.Fatalf("decoded metadata = %+v, want %+v", decodedMetadata, writtenMetadata)
	}
	if openedMetadata != writtenMetadata {
		t.Fatalf("opened metadata = %+v, want %+v", openedMetadata, writtenMetadata)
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
			// The first three checks are at ReadGraph entry, decode entry, and
			// checksum verification for this single-buffer fixture.
			ctx := &graphRestoreContext{Context: t.Context(), remaining: 3, err: tc.err}
			if _, _, err := ReadGraph(ctx, data, vectors, binding, limits, config); !errors.Is(err, tc.err) || errors.Is(err, ErrCorruptGraph) {
				t.Fatalf("ReadGraph() error = %v, want %v without corruption", err, tc.err)
			}
		})
	}
}

type graphRestoreContext struct {
	context.Context
	remaining int
	err       error
}

func (ctx *graphRestoreContext) Err() error {
	if ctx.remaining == 0 {
		return ctx.err
	}
	ctx.remaining--
	return ctx.Context.Err()
}

func TestGraphFileRoundTrip(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	spec, err := vector.NewSpec(2, vector.MetricL2Squared)
	if err != nil {
		t.Fatal(err)
	}
	vectors, err := matrix.New(spec.Dimensions(), spec.Metric(), [][]float32{{0, 0}, {1, 0}, {3, 0}, {10, 0}})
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
	want, err := index.Search(ctx, []float32{1.1, 0}, 4, QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}

	vectorRef := GraphBinding{Size: 64, SHA256: sha256.Sum256([]byte("vectors"))}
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
	restored, decodedMetadata, err := ReadGraph(ctx, encoded.Bytes(), vectors, vectorRef, limits, config)
	if err != nil {
		t.Fatal(err)
	}
	if decodedMetadata != metadata {
		t.Fatalf("decoded metadata = %+v, want %+v", decodedMetadata, metadata)
	}
	wrongBinding := vectorRef
	wrongBinding.SHA256[0] ^= 1
	for _, graph := range []*Index{index, restored} {
		if !graph.MatchesGraphFile(vectorRef, metadata.GraphBinding) || graph.MatchesGraphFile(wrongBinding, metadata.GraphBinding) {
			t.Fatal("graph file identity must match the encoded vector binding")
		}
	}
	got, err := restored.Search(ctx, []float32{1.1, 0}, 4, QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("restored search = %+v, want %+v", got, want)
	}
}

func graphV2GoldenDependencies(t *testing.T) (*matrix.Matrix, GraphBinding, Config, DecodeLimits) {
	t.Helper()

	vectors, err := matrix.New(2, vector.MetricL2Squared, [][]float32{{0, 0}, {2, 0}})
	if err != nil {
		t.Fatal(err)
	}
	return vectors,
		GraphBinding{Size: 32, SHA256: sha256.Sum256([]byte("hnsw graph v2 vectors"))},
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

func graphV2GoldenRecord(vectorRef GraphBinding) graph.Record {
	return graph.Record{
		Dimensions:    2,
		Metric:        uint8(vector.MetricL2Squared),
		Normalization: uint8(vector.NormalizationNone),
		HasEntry:      true,
		Entry:         0,
		MaxLevel:      0,
		Build: graph.BuildInfo{
			BuildVersion:          1,
			LevelGeneratorVersion: 1,
			MaxNeighbors:          2,
			LevelZeroMaxNeighbors: 4,
			EfConstruction:        4,
			Seed:                  7,
		},
		Vectors:          format.FileRef(vectorRef),
		Levels:           []uint8{0, 0},
		Level0Offsets:    []uint32{0, 1, 2},
		Level0Links:      []uint32{1, 0},
		UpperNodeOffsets: []uint32{0, 0, 0},
		UpperLinkOffsets: []uint32{0},
		UpperLinks:       []uint32{},
	}
}
