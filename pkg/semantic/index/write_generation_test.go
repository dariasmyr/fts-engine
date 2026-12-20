package index

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/storage"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

func TestSegmentReuseAcrossDivergedStorageCopies(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	root := t.TempDir()
	base := newStoreTestIndex(t)
	addTestSegment(t, ctx, base)
	first := saveTestGenerations(t, ctx, root, base, 1)[0]

	copyRoot := t.TempDir()
	if err := os.CopyFS(copyRoot, os.DirFS(root)); err != nil {
		t.Fatal(err)
	}
	if err := base.DeleteDocument(ctx, "doc"); err != nil {
		t.Fatal(err)
	}
	addTestDocumentSegment(t, ctx, base, "branch-a", []float32{3, 4})
	second, err := writeFixture(ctx, root, base, fixtureOptions{ExpectedCurrentGeneration: &first})
	if err != nil {
		t.Fatal(err)
	}
	other, err := readFixture(ctx, copyRoot, fixtureReadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := other.Index.DeleteDocument(ctx, "doc"); err != nil {
		t.Fatal(err)
	}
	addTestDocumentSegment(t, ctx, other.Index, "branch-b", []float32{5, 6})
	otherNext, err := writeFixture(ctx, copyRoot, other.Index, fixtureOptions{ExpectedCurrentGeneration: &other.Generation})
	if err != nil {
		t.Fatal(err)
	}
	if otherNext.ID != second.ID {
		t.Fatalf("branches did not reach the same generation ID: %d and %d", otherNext.ID, second.ID)
	}

	// The number matches, but the vector and graph file hashes do not. Branch A's
	// new segment is not yet present in the copy.
	if _, err := writeFixture(ctx, copyRoot, base, fixtureOptions{ExpectedCurrentGeneration: &second}); !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("diverged locator: %v", err)
	}
	if _, err := writeFixture(ctx, copyRoot, base, fixtureOptions{ExpectedCurrentGeneration: &otherNext}); !errors.Is(err, ErrStaleGeneration) {
		t.Fatal(err)
	}
	loaded, err := readFixture(ctx, copyRoot, fixtureReadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	query := [][]float32{{5, 6}}
	want, err := other.Index.Search(ctx, query, 1, QueryConfig{})
	if err != nil || len(want.Hits) != 1 {
		t.Fatalf("branch B: %+v, %v", want, err)
	}
	hits, err := loaded.Index.Search(ctx, query, 1, QueryConfig{})
	if err != nil || loaded.Generation != otherNext || len(hits.Hits) != 1 ||
		hits.Hits[0].BestChunk.DocID != "branch-b" || hits.Hits[0].BestChunkDistance != want.Hits[0].BestChunkDistance {
		t.Fatalf("copied root did not preserve branch B: %+v, %v", hits, err)
	}
}

func TestSaveRejectsCorruptExistingSegmentObject(t *testing.T) {
	t.Parallel()
	for _, fileName := range []string{vectorsFileName, graphFileName} {
		t.Run(fileName, func(t *testing.T) {
			t.Parallel()
			ctx, root := t.Context(), t.TempDir()
			idx := newStoreTestIndex(t)
			addTestSegment(t, ctx, idx)
			first := saveTestGenerations(t, ctx, root, idx, 1)[0]
			layout := storage.NewLayout(root)
			before, err := os.ReadFile(layout.Current)
			if err != nil {
				t.Fatal(err)
			}

			path := findStoredFile(t, root, fileName)
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			data[len(data)-1] ^= 1 // Keep the size valid so only hashing can detect the change.
			if err := os.WriteFile(path, data, 0o600); err != nil {
				t.Fatal(err)
			}

			if _, err := writeFixture(ctx, root, idx, fixtureOptions{ExpectedCurrentGeneration: &first}); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("writeFixture() error = %v, want ErrCorrupt", err)
			}
			after, err := os.ReadFile(layout.Current)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(before, after) {
				t.Fatal("CURRENT changed after rejecting a corrupt segment")
			}
		})
	}
}

func TestSaveDoesNotReuseDifferentGraphForSameVectors(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	root := t.TempDir()
	idx := newStoreTestIndex(t)
	for i, doc := range []document.ID{"a", "b", "c"} {
		if err := idx.AddDocument(ctx, doc, []ChunkEmbedding{{
			Ref:       Ref{ID: ChunkID(doc), DocID: doc, Field: document.DefaultField, EndByte: 1},
			Embedding: []float32{float32(i), 2},
		}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := idx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	first := saveTestGenerations(t, ctx, root, idx, 1)[0]
	metadata, err := capture(ctx, idx)
	if err != nil || len(metadata.Segments) != 1 {
		t.Fatalf("committed segments: %d, %v", len(metadata.Segments), err)
	}
	vectorFile, err := os.ReadFile(findStoredFile(t, root, vectorsFileName))
	if err != nil {
		t.Fatal(err)
	}
	binding := hnsw.FileRef{Size: uint64(len(vectorFile)), SHA256: sha256.Sum256(vectorFile)}
	graphFile, err := os.ReadFile(findStoredFile(t, root, graphFileName))
	if err != nil {
		t.Fatal(err)
	}
	// VHNG v2 places level-0 offsets after the header and padded node levels.
	// Change one adjacency list's order without changing its shape or binding.
	headerSize := int(binary.LittleEndian.Uint16(graphFile[6:8]))
	const nodes = 3
	offsets := graphFile[headerSize+4 : headerSize+4+4*(nodes+1)]
	neighbors := graphFile[headerSize+4+len(offsets):]
	changed := false
	for i := range nodes {
		start := int(binary.LittleEndian.Uint32(offsets[4*i:]))
		end := int(binary.LittleEndian.Uint32(offsets[4*(i+1):]))
		if end-start >= 2 {
			first := binary.LittleEndian.Uint32(neighbors[4*start:])
			second := binary.LittleEndian.Uint32(neighbors[4*(start+1):])
			binary.LittleEndian.PutUint32(neighbors[4*start:], second)
			binary.LittleEndian.PutUint32(neighbors[4*(start+1):], first)
			changed = true
			break
		}
	}
	if !changed {
		t.Fatal("fixture must have a node with at least two neighbors")
	}
	body := graphFile[:len(graphFile)-4]
	binary.LittleEndian.PutUint32(graphFile[len(body):], crc32.ChecksumIEEE(body))
	config := hnsw.Config{Build: metadata.Revision.Config.Build, Search: metadata.Revision.Config.Operational.SearchDefaults}
	limits := hnsw.DecodeLimits{MaxGraphBytes: 4096, MaxVectorBytes: 4096, MaxLinks: 128, MaxDimensions: 2, MaxVectors: nodes}
	metadata.Segments[0].Index, _, err = hnsw.DecodeGraph(ctx, graphFile, metadata.Segments[0].Index.Vectors(), binding, limits, config)
	if err != nil {
		t.Fatal(err)
	}
	restored, err := restore(ctx, metadata)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writeFixture(ctx, root, restored, fixtureOptions{ExpectedCurrentGeneration: &first}); !errors.Is(err, ErrStaleGeneration) {
		t.Fatal(err)
	}
	loaded, err := readFixture(ctx, root, fixtureReadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	reloaded, err := capture(ctx, loaded.Index)
	if err != nil || len(reloaded.Segments) != 1 {
		t.Fatalf("reloaded segments: %d, %v", len(reloaded.Segments), err)
	}
	var buf bytes.Buffer
	if _, err := reloaded.Segments[0].Index.WriteGraph(ctx, &buf, binding); err != nil {
		t.Fatal(err)
	}
	if loaded.Generation != first || bytes.Equal(buf.Bytes(), graphFile) {
		t.Fatal("a different graph replaced an immutable segment")
	}
}
