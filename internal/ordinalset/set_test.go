package ordinalset

import (
	"errors"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func TestSetUpdatesAreImmutable(t *testing.T) {
	original, err := New(130, 1, 65)
	if err != nil {
		t.Fatal(err)
	}
	updated, err := original.WithChanges(131, []vector.Ordinal{129, 130}, []vector.Ordinal{1})
	if err != nil {
		t.Fatal(err)
	}
	if !original.Allows(1) || original.Allows(129) || original.TotalOrdinalCount() != 130 {
		t.Fatalf("original mutated: count=%d words=%v", original.TotalOrdinalCount(), original.SnapshotWords())
	}
	if updated.Allows(1) || !updated.Allows(65) || !updated.Allows(129) || !updated.Allows(130) {
		t.Fatalf("updated set has unexpected membership: %v", updated.SnapshotWords())
	}
	if updated.AllowedOrdinalCount() != 3 {
		t.Fatalf("allowed count = %d, want 3", updated.AllowedOrdinalCount())
	}
}

func TestSetRejectsInvalidChanges(t *testing.T) {
	set := Full(2)
	if _, err := set.WithChanges(1, nil, nil); !errors.Is(err, ErrShrink) {
		t.Fatalf("WithChanges(shrink) error = %v, want ErrShrink", err)
	}
	if _, err := set.WithChanges(2, []vector.Ordinal{1}, []vector.Ordinal{1}); !errors.Is(err, ErrConflictingOrdinals) {
		t.Fatalf("WithChanges(conflict) error = %v, want ErrConflictingOrdinals", err)
	}
}

func TestFromWordsCopiesAndValidates(t *testing.T) {
	words := []uint64{1, 2, 3}
	set, err := FromWords(130, words)
	if err != nil {
		t.Fatal(err)
	}
	words[0] = 0
	if !set.Allows(0) || !set.Allows(65) || !set.Allows(128) || !set.Allows(129) {
		t.Fatalf("restored membership = %v", set.SnapshotWords())
	}
	if set.AllowedOrdinalCount() != 4 {
		t.Fatalf("allowed count = %d, want 4", set.AllowedOrdinalCount())
	}
	if _, err := FromWords(130, []uint64{0, 0, 4}); err == nil {
		t.Fatal("FromWords() accepted a non-zero trailing bit")
	}
	if _, err := FromWords(130, []uint64{0}); err == nil {
		t.Fatal("FromWords() accepted the wrong word count")
	}
}
