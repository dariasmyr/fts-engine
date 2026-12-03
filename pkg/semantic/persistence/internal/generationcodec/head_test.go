package generationcodec

import (
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/internal/binio/record"
)

func TestHeadRoundTrip(t *testing.T) {
	t.Parallel()

	limits := record.Limits{MaxFileBytes: 1024}
	want := Head{GenerationID: 7, ManifestHash: sha256.Sum256([]byte("manifest"))}
	data, err := EncodeHead(want, limits)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeHead(data, limits)
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("decoded head = %+v, want %+v", got, want)
	}
}

func TestHeadRejectsZeroGeneration(t *testing.T) {
	t.Parallel()

	if _, err := EncodeHead(Head{}, record.Limits{MaxFileBytes: 1024}); !errors.Is(err, record.ErrCorrupt) {
		t.Fatalf("EncodeHead() error = %v, want record.ErrCorrupt", err)
	}
}
