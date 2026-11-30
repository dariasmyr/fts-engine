package semanticpersist

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storagefiles"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

func TestSegmentReuseAcrossDivergedStorageCopies(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	root := t.TempDir()
	base := newTestIndex(t)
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
	second, err := Save(ctx, root, base, SaveOptions{ExpectedCurrentGeneration: &first})
	if err != nil {
		t.Fatal(err)
	}
	other, err := Load(ctx, copyRoot, LoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := other.Index.DeleteDocument(ctx, "doc"); err != nil {
		t.Fatal(err)
	}
	addTestDocumentSegment(t, ctx, other.Index, "branch-b", []float32{5, 6})
	otherNext, err := Save(ctx, copyRoot, other.Index, SaveOptions{ExpectedCurrentGeneration: &Generation{ID: other.Generation.ID}})
	if err != nil {
		t.Fatal(err)
	}
	if otherNext.ID != second.ID {
		t.Fatalf("branches did not reach the same generation ID: %d and %d", otherNext.ID, second.ID)
	}

	// The number matches, but the matrix and graph hashes do not. Branch A's
	// new segment is not yet present in the copy.
	if _, err := Save(ctx, copyRoot, base, SaveOptions{ExpectedCurrentGeneration: &second}); err != nil {
		t.Fatal(err)
	}
	loaded, err := Load(ctx, copyRoot, LoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	hits, err := loaded.Index.Search(ctx, [][]float32{{3, 4}}, 1, index.QueryConfig{})
	if err != nil || len(hits.Hits) != 1 || hits.Hits[0].DocID != "branch-a" || hits.Hits[0].Distance != 0 {
		t.Fatalf("copied root did not persist branch A: %+v, %v", hits, err)
	}
}

func TestSaveRejectsCorruptExistingSegmentObject(t *testing.T) {
	t.Parallel()
	for _, fileName := range []string{vectorsFileName, graphFileName} {
		t.Run(fileName, func(t *testing.T) {
			t.Parallel()
			ctx, root := t.Context(), t.TempDir()
			idx := newTestIndex(t)
			addTestSegment(t, ctx, idx)
			first := saveTestGenerations(t, ctx, root, idx, 1)[0]
			layout := storagefiles.NewLayout(root)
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

			if _, err := Save(ctx, root, idx, SaveOptions{ExpectedCurrentGeneration: &first}); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("Save() error = %v, want ErrCorrupt", err)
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
	idx := newTestIndex(t)
	for i, doc := range []fts.DocID{"a", "b", "c"} {
		if err := idx.AddDocument(ctx, doc, []index.ChunkEmbedding{{
			Ref:       index.Ref{ID: index.ChunkID(doc), DocID: doc, Field: fts.DefaultField, EndByte: 1},
			Embedding: []float32{float32(i), 2},
		}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := idx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	first := saveTestGenerations(t, ctx, root, idx, 1)[0]
	metadata, physical, err := idx.CommittedData(ctx)
	if err != nil || len(physical) != 1 {
		t.Fatalf("committed segments: %d, %v", len(physical), err)
	}
	vectorFile, err := os.ReadFile(findStoredFile(t, root, vectorsFileName))
	if err != nil {
		t.Fatal(err)
	}
	binding := hnsw.GraphBinding{Size: uint64(len(vectorFile)), SHA256: sha256.Sum256(vectorFile)}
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
	config := hnsw.Config{Build: metadata.Config.Build, Search: metadata.Config.Operational.SearchDefaults}
	limits := hnsw.DecodeLimits{MaxGraphBytes: 4096, MaxVectorBytes: 4096, MaxLinks: 128, MaxDimensions: 2, MaxVectors: nodes}
	physical[0], _, err = hnsw.ReadGraph(ctx, graphFile, physical[0].Matrix(), binding, limits, config)
	if err != nil {
		t.Fatal(err)
	}
	restored, err := index.Restore(ctx, metadata, physical)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Save(ctx, root, restored, SaveOptions{ExpectedCurrentGeneration: &first}); err != nil {
		t.Fatal(err)
	}
	loaded, err := Load(ctx, root, LoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	_, reloaded, err := loaded.Index.CommittedData(ctx)
	if err != nil || len(reloaded) != 1 {
		t.Fatalf("reloaded segments: %d, %v", len(reloaded), err)
	}
	var buf bytes.Buffer
	if _, err := reloaded[0].WriteGraph(ctx, &buf, binding); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(buf.Bytes(), graphFile) {
		t.Fatal("save reused the old graph despite matching only the vectors")
	}
}
