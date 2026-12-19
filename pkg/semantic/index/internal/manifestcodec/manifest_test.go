package manifestcodec

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"reflect"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/internal/binio/record"
)

func TestManifestRoundTrip(t *testing.T) {
	t.Parallel()

	limits := Config{
		Limits:      record.Limits{MaxFileBytes: 4096, MaxStringBytes: 128},
		MaxSegments: 2,
	}
	want := Manifest{
		GenerationID:       3,
		ParentGenerationID: 1,
		ParentManifestHash: sha256.Sum256([]byte("parent")),
		Segments: []SegmentRef{{
			SegmentDirName: "seg-test",
			VectorsFile:    binio.FileRef{Size: 10, SHA256: sha256.Sum256([]byte("vectors"))},
			GraphFile:      binio.FileRef{Size: 20, SHA256: sha256.Sum256([]byte("graph"))},
		}},
		MetadataRef: binio.FileRef{Size: 30, SHA256: sha256.Sum256([]byte("state"))},
	}
	data, _, err := Encode(want, limits)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(data, limits)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("decoded manifest = %+v, want %+v", got, want)
	}
	binary.LittleEndian.PutUint16(data[4:], 6)
	if _, err := Decode(data, limits); !errors.Is(err, record.ErrUnsupportedVersion) {
		t.Fatalf("v6: %v", err)
	}
	for _, parent := range []uint64{0, 3, 4} {
		want.ParentGenerationID = parent
		if _, _, err := Encode(want, limits); !errors.Is(err, record.ErrCorrupt) {
			t.Fatalf("parent %d: %v", parent, err)
		}
	}
}

func TestManifestRejectsSegmentLimit(t *testing.T) {
	t.Parallel()

	ref := binio.FileRef{Size: 1, SHA256: sha256.Sum256([]byte("file"))}
	value := Manifest{
		GenerationID: 1,
		Segments:     []SegmentRef{{SegmentDirName: "one", VectorsFile: ref, GraphFile: ref}, {SegmentDirName: "two", VectorsFile: ref, GraphFile: ref}},
		MetadataRef:  ref,
	}
	limits := Config{
		Limits:      record.Limits{MaxFileBytes: 4096, MaxStringBytes: 128},
		MaxSegments: 1,
	}
	if _, _, err := Encode(value, limits); !errors.Is(err, record.ErrLimitExceeded) {
		t.Fatalf("Encode() error = %v, want record.ErrLimitExceeded", err)
	}
}
