package hnswformat

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

const (
	graphV2GoldenFile   = "graph_v2.golden"
	graphV2GoldenSHA256 = "df40152c1cb11cfaa79246c39cff05eb2ba913fca2325d89b53d9f1721a7c113"
)

func TestGraphFileV2Compatibility(t *testing.T) {
	t.Parallel()

	vectors, vectorRef, _, limits := graphV2GoldenDependencies(t)
	wantBytes, err := os.ReadFile(filepath.Join("testdata", graphV2GoldenFile))
	if err != nil {
		t.Fatal(err)
	}

	var encoded bytes.Buffer
	wantGraph := graphV2GoldenRecord(vectorRef)
	writtenMetadata, err := encodeGraph(&encoded, wantGraph)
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

	decoded, decodedMetadata, err := decodeGraph(t.Context(), wantBytes, graphDecodeConfig{
		MaxGraphBytes: limits.MaxGraphBytes,
		MaxVectors:    uint64(limits.MaxVectors),
		MaxLinks:      limits.MaxGraphLinks,
		MaxDimensions: uint64(limits.MaxDimensions),
		MaxLevel:      maxPersistedHNSWLevel,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(decoded, wantGraph) {
		t.Fatalf("decoded graph = %+v, want %+v", decoded, wantGraph)
	}
	if decodedMetadata != writtenMetadata {
		t.Fatalf("decoded metadata = %+v, want %+v", decodedMetadata, writtenMetadata)
	}

	graph, openedMetadata, err := OpenGraphFile(t.Context(), wantBytes, vectors, vectorRef, limits)
	if err != nil {
		t.Fatal(err)
	}
	if openedMetadata != writtenMetadata {
		t.Fatalf("opened metadata = %+v, want %+v", openedMetadata, writtenMetadata)
	}

	var roundTrip bytes.Buffer
	roundTripMetadata, err := WriteGraphFile(t.Context(), &roundTrip, graph, vectorRef)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(roundTrip.Bytes(), wantBytes) {
		t.Fatal("OpenGraphFile/WriteGraphFile changed graph v2 bytes")
	}
	if roundTripMetadata != writtenMetadata {
		t.Fatalf("round-trip metadata = %+v, want %+v", roundTripMetadata, writtenMetadata)
	}
}

func TestGraphFileRoundTrip(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	spec, err := vector.NewSpec(2, vector.MetricL2Squared)
	if err != nil {
		t.Fatal(err)
	}
	vectors, err := vector.NewMatrix(spec.Dimensions(), spec.Metric(), [][]float32{{0, 0}, {1, 0}, {3, 0}, {10, 0}})
	if err != nil {
		t.Fatal(err)
	}
	config := hnsw.Config{
		Build:  hnsw.BuildConfig{MaxNeighbors: 2, EfConstruction: 4, Seed: 7},
		Search: hnsw.SearchConfig{EfSearch: 4, VisitLimit: 4},
	}
	index, err := hnsw.Build(ctx, vectors, config)
	if err != nil {
		t.Fatal(err)
	}
	want, err := index.Search(ctx, []float32{1.1, 0}, 4, hnsw.QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}

	vectorRef := FileRef{Size: 64, SHA256: sha256.Sum256([]byte("vectors"))}
	var encoded bytes.Buffer
	metadata, err := WriteGraphFile(ctx, &encoded, index.Graph(), vectorRef)
	if err != nil {
		t.Fatal(err)
	}
	encodedSize, err := GraphFileSize(index.Graph().Stats())
	if err != nil {
		t.Fatal(err)
	}
	if encodedSize != metadata.Size {
		t.Fatalf("GraphFileSize() = %d, want %d", encodedSize, metadata.Size)
	}
	limits := Config{
		MaxFileBytes:   1 << 20,
		MaxGraphBytes:  1 << 20,
		MaxVectorBytes: 1 << 20,
		MaxVectors:     16,
		MaxGraphLinks:  1024,
		MaxDimensions:  16,
		MaxK:           16,
	}
	restoredGraph, decodedMetadata, err := OpenGraphFile(ctx, encoded.Bytes(), vectors, vectorRef, limits)
	if err != nil {
		t.Fatal(err)
	}
	if decodedMetadata != metadata {
		t.Fatalf("decoded metadata = %+v, want %+v", decodedMetadata, metadata)
	}
	restored, err := hnsw.New(restoredGraph, vectors, config)
	if err != nil {
		t.Fatal(err)
	}
	got, err := restored.Search(ctx, []float32{1.1, 0}, 4, hnsw.QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("restored search = %+v, want %+v", got, want)
	}
}

func graphV2GoldenDependencies(t *testing.T) (*vector.Matrix, FileRef, hnsw.Config, Config) {
	t.Helper()

	vectors, err := vector.NewMatrix(2, vector.MetricL2Squared, [][]float32{{0, 0}, {2, 0}})
	if err != nil {
		t.Fatal(err)
	}
	return vectors,
		FileRef{Size: 32, SHA256: sha256.Sum256([]byte("hnsw graph v2 vectors"))},
		hnsw.Config{
			Build:  hnsw.BuildConfig{MaxNeighbors: 2, EfConstruction: 4, Seed: 7},
			Search: hnsw.SearchConfig{EfSearch: 2, VisitLimit: 2},
		},
		Config{
			MaxFileBytes:   1 << 20,
			MaxGraphBytes:  1 << 20,
			MaxVectorBytes: 1 << 20,
			MaxVectors:     16,
			MaxGraphLinks:  1024,
			MaxDimensions:  16,
			MaxK:           16,
		}
}

func graphV2GoldenRecord(vectorRef FileRef) graphRecord {
	return graphRecord{
		Dimensions:    2,
		Metric:        uint8(vector.MetricL2Squared),
		Normalization: uint8(vector.NormalizationNone),
		HasEntry:      true,
		Entry:         0,
		MaxLevel:      0,
		Build: graphBuildInfo{
			BuildVersion:          1,
			LevelGeneratorVersion: 1,
			MaxNeighbors:          2,
			LevelZeroMaxNeighbors: 4,
			EfConstruction:        4,
			Seed:                  7,
		},
		Vectors:          vectorRef,
		Levels:           []uint8{0, 0},
		Level0Offsets:    []uint32{0, 1, 2},
		Level0Links:      []uint32{1, 0},
		UpperNodeOffsets: []uint32{0, 0, 0},
		UpperLinkOffsets: []uint32{0},
		UpperLinks:       []uint32{},
	}
}
