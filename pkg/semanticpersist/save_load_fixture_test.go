package semanticpersist

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storagefiles"
)

func TestLoadBaselineMixedVectorVersions(t *testing.T) {
	t.Parallel()
	ctx, root := t.Context(), t.TempDir()
	fixture := os.DirFS("testdata/round4-mixed")
	if err := os.CopyFS(root, fixture); err != nil {
		t.Fatal(err)
	}
	loaded, err := Load(ctx, root, LoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Generation.ID != 3 {
		t.Fatalf("loaded generation = %d, want 3", loaded.Generation.ID)
	}
	result, err := loaded.Index.Search(ctx, [][]float32{{3, 4}}, 2, index.QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Hits) != 2 || result.Hits[0].DocID != "doc-v3" || result.Hits[0].Distance != 0 ||
		result.Hits[1].DocID != "doc" || result.Hits[1].Distance != 8 {
		t.Fatalf("unexpected fixture hits: %+v", result.Hits)
	}

	layout := storagefiles.NewLayout(root)
	readManifest := func(id uint64) generationformat.Manifest {
		t.Helper()
		settings, err := storagefiles.NewSettings(storagefiles.Limits{})
		if err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(layout.Manifest(id))
		if err != nil {
			t.Fatal(err)
		}
		manifest, err := generationformat.DecodeManifest(data, settings.Limits.ManifestConfig())
		if err != nil {
			t.Fatal(err)
		}
		return manifest
	}
	before := readManifest(loaded.Generation.ID)
	if len(before.Segments) != 2 {
		t.Fatalf("fixture segment count = %d, want 2", len(before.Segments))
	}
	for i, ref := range before.Segments {
		data, err := os.ReadFile(filepath.Join(layout.Segment(ref.ObjectID), vectorsFileName))
		if err != nil {
			t.Fatal(err)
		}
		if len(data) < 6 || binary.LittleEndian.Uint16(data[4:6]) != uint16(2+i) {
			t.Fatalf("unexpected fixture SVEC header in segment %d", i)
		}
	}
	next, err := Save(ctx, root, loaded.Index, SaveOptions{ExpectedCurrentGeneration: &loaded.Generation})
	if err != nil {
		t.Fatal(err)
	}
	after := readManifest(next.ID)
	if len(after.Segments) != 2 {
		t.Fatalf("resaved segment count = %d, want 2", len(after.Segments))
	}
	if after.Segments[1] != before.Segments[1] {
		t.Fatalf("canonical segment reference changed: got %+v, want %+v", after.Segments[1], before.Segments[1])
	}
	if after.Segments[0] == before.Segments[0] {
		t.Fatal("resaved legacy segment still references the v2 object")
	}
	data, err := os.ReadFile(filepath.Join(layout.Segment(after.Segments[0].ObjectID), vectorsFileName))
	if err != nil {
		t.Fatal(err)
	}
	if len(data) < 6 || binary.LittleEndian.Uint16(data[4:6]) != 3 {
		t.Fatal("resaved legacy segment does not have a v3 header")
	}
	if after.MetadataRef != before.MetadataRef {
		t.Fatalf("unchanged metadata ref changed: got %+v, want %+v", after.MetadataRef, before.MetadataRef)
	}
}
