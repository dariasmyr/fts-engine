package storage

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestGenerationIDsIgnoreNonCanonicalNames(t *testing.T) {
	t.Parallel()
	layout := NewLayout(t.TempDir())
	if err := layout.Validate(); !os.IsNotExist(err) {
		t.Fatalf("missing layout: %v", err)
	}
	if _, err := layout.Prepare(); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{
		"00000000000000000010", "00000000000000000002", "18446744073709551615",
		"00000000000000000000", "18446744073709551616", "3", ".tmp-gen-4", "0000000000000000000x",
	} {
		if err := os.Mkdir(filepath.Join(layout.Generations, name), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	ids, err := layout.GenerationIDs()
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(ids, []uint64{2, 10, ^uint64(0)}) {
		t.Fatalf("unexpected generation IDs: %v", ids)
	}
}
