package semanticpersist

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage/segment"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storagefiles"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

// The on-disk names are part of the compatibility contract.
const (
	vectorsFileName  = "vectors.bin"
	graphFileName    = "graph.bin"
	manifestFileName = "manifest.bin"
	metadataFileName = "index-metadata.bin"
)

func TestOperationsRejectCorruptSegmentObject(t *testing.T) {
	tests := []struct {
		name string
		run  func(context.Context, string, uint64) error
	}{
		{
			name: "load",
			run: func(ctx context.Context, root string, _ uint64) error {
				_, err := Load(ctx, root, LoadOptions{})
				return err
			},
		},
		{
			name: "prune",
			run: func(ctx context.Context, root string, _ uint64) error {
				_, err := Prune(ctx, root, PruneOptions{RetainGenerations: 1})
				return err
			},
		},
		{
			name: "recover",
			run: func(ctx context.Context, root string, generationID uint64) error {
				return SetCurrentGeneration(ctx, root, SetCurrentGenerationOptions{Generation: Generation{ID: generationID}})
			},
		},
	}
	corruptions := []struct {
		name     string
		fileName string
	}{
		{name: "vectors", fileName: vectorsFileName},
		{name: "graph", fileName: graphFileName},
	}
	for _, operation := range tests {
		for _, corruption := range corruptions {
			t.Run(operation.name+"/"+corruption.name, func(t *testing.T) {
				t.Parallel()

				ctx := context.Background()
				root := t.TempDir()
				index := newTestIndex(t)
				addTestSegment(t, ctx, index)
				generation := saveTestGenerations(t, ctx, root, index, 1)[0]
				corruptFirstSegmentFile(t, root, corruption.fileName)

				if err := operation.run(ctx, root, generation.ID); !errors.Is(err, ErrCorrupt) {
					t.Fatalf("operation error = %v, want ErrCorrupt", err)
				}
			})
		}
	}
}

func TestLoadReadsLegacyV2VectorFile(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	index := newTestIndex(t)
	addTestSegment(t, ctx, index)
	generation := saveTestGenerations(t, ctx, root, index, 1)[0]
	_, segmentIndexes, err := index.CommittedData(ctx)
	if err != nil {
		t.Fatal(err)
	}

	settings, err := storagefiles.NewSettings(storagefiles.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	l := storagefiles.NewLayout(root)
	manifestData, err := os.ReadFile(l.Manifest(generation.ID))
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := generationformat.DecodeManifest(manifestData, settings.Limits.ManifestConfig())
	if err != nil {
		t.Fatal(err)
	}
	original := manifest.Segments[0]
	vectorsData, err := os.ReadFile(filepath.Join(l.Segment(original.ObjectID), vectorsFileName))
	if err != nil {
		t.Fatal(err)
	}
	binary.LittleEndian.PutUint16(vectorsData[4:6], 2)
	binary.LittleEndian.PutUint32(vectorsData[20:24], 16)
	body := vectorsData[:len(vectorsData)-4]
	binary.LittleEndian.PutUint32(vectorsData[len(body):], crc32.ChecksumIEEE(body))
	vectorsRef := generationformat.FileRef{Size: uint64(len(vectorsData)), SHA256: sha256.Sum256(vectorsData)}

	var graphData bytes.Buffer
	graphMetadata, err := segmentIndexes[0].WriteGraph(ctx, &graphData, hnsw.GraphBinding{
		Size: vectorsRef.Size, SHA256: vectorsRef.SHA256,
	})
	if err != nil {
		t.Fatal(err)
	}
	graphRef := generationformat.FileRef{Size: graphMetadata.Size, SHA256: graphMetadata.SHA256}
	legacyRef := generationformat.SegmentRef{
		ObjectID: segment.ObjectID(vectorsRef, graphRef), Vectors: vectorsRef, Graph: graphRef,
	}
	legacyPath := l.Segment(legacyRef.ObjectID)
	if err := os.Mkdir(legacyPath, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(legacyPath, vectorsFileName), vectorsData, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(legacyPath, graphFileName), graphData.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}

	manifest.Segments[0] = legacyRef
	manifestData, manifestRef, err := generationformat.EncodeManifest(manifest, settings.Limits.ManifestConfig())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(l.Manifest(generation.ID), manifestData, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := storage.NewCurrentFile(l, settings).Replace(ctx, generationformat.Head{
		GenerationID: generation.ID, ManifestHash: manifestRef.SHA256,
	}); err != nil {
		t.Fatal(err)
	}

	loadedResult, err := Load(ctx, root, LoadOptions{})
	loaded := loadedResult.Index
	if err != nil {
		t.Fatal(err)
	}
	if got := loaded.Statistics(); got.Documents != 1 || got.LiveVectors != 1 {
		t.Fatalf("loaded legacy statistics = %+v", got)
	}
	next, err := Save(ctx, root, loaded, SaveOptions{ExpectedCurrentGeneration: &loadedResult.Generation})
	if err != nil {
		t.Fatal(err)
	}
	nextManifestData, err := os.ReadFile(l.Manifest(next.ID))
	if err != nil {
		t.Fatal(err)
	}
	nextManifest, err := generationformat.DecodeManifest(nextManifestData, settings.Limits.ManifestConfig())
	if err != nil {
		t.Fatal(err)
	}
	if len(nextManifest.Segments) != 1 || nextManifest.Segments[0] != original {
		t.Fatalf("resaved segment = %+v, want original v3 object %+v", nextManifest.Segments, original)
	}
	if _, err := Prune(ctx, root, PruneOptions{RetainGenerations: 1}); err != nil {
		t.Fatal(err)
	}
}

func TestPersistedVectorIdentityDoesNotDependOnSearchPolicy(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	var hashes [2][sha256.Size]byte
	for i, maxCandidates := range []int{8, 16} {
		index, err := index.New(index.Config{
			Dimensions: 2,
			Metric:     vector.MetricL2Squared,
			Operational: index.OperationalLimits{
				Capacity:  index.CapacityLimits{MaxLiveVectors: 16},
				Ingestion: index.IngestionLimits{MaxChunksPerDocument: 2},
				Search: index.SearchLimits{
					MaxResults: 4, MaxCandidateChunks: maxCandidates, MaxChunksPerResult: 2,
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		addTestSegment(t, ctx, index)
		root := t.TempDir()
		saveTestGenerations(t, ctx, root, index, 1)
		data, err := os.ReadFile(findStoredFile(t, root, vectorsFileName))
		if err != nil {
			t.Fatal(err)
		}
		hashes[i] = sha256.Sum256(data)
	}
	if hashes[0] != hashes[1] {
		t.Fatalf("vector hashes differ by search policy: %x != %x", hashes[0], hashes[1])
	}
}

func corruptFirstSegmentFile(t *testing.T, root, fileName string) {
	t.Helper()

	l := storagefiles.NewLayout(root)
	entries, err := os.ReadDir(l.Segments)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("segment objects = %d, want 1", len(entries))
	}
	path := filepath.Join(l.Segments, entries[0].Name(), fileName)
	if err := os.WriteFile(path, []byte("corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}
}
