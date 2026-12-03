package generationcodec

import (
	"crypto/sha256"
	"errors"
	"reflect"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/internal/binio/record"
)

func TestManifestRoundTrip(t *testing.T) {
	t.Parallel()

	limits := Config{
		Limits:      record.Limits{MaxFileBytes: 4096, MaxStringBytes: 128},
		MaxSegments: 2,
	}
	want := Manifest{
		GenerationID: 3,
		Segments: []SegmentRef{{
			SegmentDirName: "seg-test",
			VectorsFile:    FileRef{Size: 10, SHA256: sha256.Sum256([]byte("vectors"))},
			GraphFile:      FileRef{Size: 20, SHA256: sha256.Sum256([]byte("graph"))},
		}},
		MetadataRef: FileRef{Size: 30, SHA256: sha256.Sum256([]byte("state"))},
	}
	data, _, err := EncodeManifest(want, limits)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeManifest(data, limits)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("decoded manifest = %+v, want %+v", got, want)
	}
}

func TestManifestRejectsSegmentLimit(t *testing.T) {
	t.Parallel()

	ref := FileRef{Size: 1, SHA256: sha256.Sum256([]byte("file"))}
	value := Manifest{
		GenerationID: 1,
		Segments:     []SegmentRef{{SegmentDirName: "one", VectorsFile: ref, GraphFile: ref}, {SegmentDirName: "two", VectorsFile: ref, GraphFile: ref}},
		MetadataRef:  ref,
	}
	limits := Config{
		Limits:      record.Limits{MaxFileBytes: 4096, MaxStringBytes: 128},
		MaxSegments: 1,
	}
	if _, _, err := EncodeManifest(value, limits); !errors.Is(err, record.ErrLimitExceeded) {
		t.Fatalf("EncodeManifest() error = %v, want record.ErrLimitExceeded", err)
	}
}
