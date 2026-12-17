package currentcodec

import (
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/internal/binio/record"
)

func TestCurrentRoundTrip(t *testing.T) {
	t.Parallel()

	limits := record.Limits{MaxFileBytes: 1024}
	want := Current{GenerationID: 7, ManifestHash: sha256.Sum256([]byte("manifest"))}
	data, err := Encode(want, limits)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(data, limits)
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("decoded CURRENT = %+v, want %+v", got, want)
	}
}

func TestCurrentRejectsZeroGeneration(t *testing.T) {
	t.Parallel()

	if _, err := Encode(Current{}, record.Limits{MaxFileBytes: 1024}); !errors.Is(err, record.ErrCorrupt) {
		t.Fatalf("Encode() error = %v, want record.ErrCorrupt", err)
	}
}
