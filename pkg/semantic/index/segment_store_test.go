package index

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

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/currentcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/manifestcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/storage"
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
		run  func(context.Context, string, Generation) error
	}{
		{
			name: "load",
			run: func(ctx context.Context, root string, _ Generation) error {
				_, err := Open(ctx, root, OpenOptions{})
				return err
			},
		},
		{
			name: "prune",
			run: func(ctx context.Context, root string, _ Generation) error {
				_, err := Prune(ctx, root, PruneOptions{RetainGenerations: 1})
				return err
			},
		},
		{
			name: "recover",
			run: func(ctx context.Context, root string, generation Generation) error {
				return RestoreGeneration(ctx, root, RestoreGenerationOptions{Generation: generation})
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
				index := newStoreTestIndex(t)
				addTestSegment(t, ctx, index)
				generation := saveTestGenerations(t, ctx, root, index, 1)[0]
				corruptFirstSegmentFile(t, root, corruption.fileName)

				if err := operation.run(ctx, root, generation); !errors.Is(err, ErrCorrupt) {
					t.Fatalf("operation error = %v, want ErrCorrupt", err)
				}
			})
		}
	}
}

func TestOpenRejectsV2VectorFile(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	index := newStoreTestIndex(t)
	addTestSegment(t, ctx, index)
	generation := saveTestGenerations(t, ctx, root, index, 1)[0]
	snapshot, err := capture(ctx, index)
	if err != nil {
		t.Fatal(err)
	}

	settings, err := newSettings(Limits{})
	if err != nil {
		t.Fatal(err)
	}
	l := storage.NewLayout(root)
	manifestData, err := os.ReadFile(l.Manifest(generation.ID))
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := manifestcodec.Decode(manifestData, settings.limits.manifestConfig())
	if err != nil {
		t.Fatal(err)
	}
	original := manifest.Segments[0]
	vectorsData, err := os.ReadFile(filepath.Join(l.Segment(original.SegmentDirName), vectorsFileName))
	if err != nil {
		t.Fatal(err)
	}
	binary.LittleEndian.PutUint16(vectorsData[4:6], 2)
	binary.LittleEndian.PutUint32(vectorsData[20:24], 16)
	body := vectorsData[:len(vectorsData)-4]
	binary.LittleEndian.PutUint32(vectorsData[len(body):], crc32.ChecksumIEEE(body))
	vectorsRef := binio.FileRef{Size: uint64(len(vectorsData)), SHA256: sha256.Sum256(vectorsData)}

	var graphData bytes.Buffer
	graphMetadata, err := snapshot.Segments[0].Index.WriteGraph(ctx, &graphData, hnsw.FileRef{
		Size: vectorsRef.Size, SHA256: vectorsRef.SHA256,
	})
	if err != nil {
		t.Fatal(err)
	}
	graphRef := binio.FileRef{Size: graphMetadata.Size, SHA256: graphMetadata.SHA256}
	legacyRef := manifestcodec.SegmentRef{
		SegmentDirName: objectID(vectorsRef, graphRef), VectorsFile: vectorsRef, GraphFile: graphRef,
	}
	legacyPath := l.Segment(legacyRef.SegmentDirName)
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
	manifestData, manifestRef, err := manifestcodec.Encode(manifest, settings.limits.manifestConfig())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(l.Manifest(generation.ID), manifestData, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := replaceTestCurrent(ctx, root, settings, currentcodec.Current{
		GenerationID: generation.ID, ManifestHash: manifestRef.SHA256,
	}); err != nil {
		t.Fatal(err)
	}

	store, err := newStoreState(ctx, root, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	opened, err := store.open(ctx, OpenOptions{})
	if !errors.Is(err, ErrUnsupportedVersion) || opened != (Store{}) || store.idx != (Index{}) || store.cache != nil {
		t.Fatalf("Open of SVEC v2 = %+v, %v; want no index or cached generation and ErrUnsupportedVersion", opened, err)
	}
}

func TestPersistedVectorIdentityDoesNotDependOnSearchPolicy(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	var hashes [2][sha256.Size]byte
	for i, maxCandidates := range []int{8, 16} {
		index, err := New(Config{
			Dimensions: 2,

			Operational: OperationalLimits{
				Capacity:  CapacityLimits{MaxLiveVectors: 16},
				Ingestion: IngestionLimits{MaxChunksPerDocument: 2},
				Search: SearchLimits{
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

	l := storage.NewLayout(root)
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
