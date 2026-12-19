package manifestcodec

import (
	"crypto/sha256"
	"reflect"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/internal/binio/record"
)

func FuzzDecode(f *testing.F) {
	limits := Config{
		Limits:      record.Limits{MaxFileBytes: 1 << 20, MaxStringBytes: 1024},
		MaxSegments: 16,
	}
	vectorHash := sha256.Sum256([]byte("vectors"))
	graphHash := sha256.Sum256([]byte("graph"))
	sstaHash := sha256.Sum256([]byte("state"))
	seed, _, err := Encode(Manifest{
		GenerationID: 1,
		Segments: []SegmentRef{{
			SegmentDirName: "segment", VectorsFile: binio.FileRef{Size: 10, SHA256: vectorHash},
			GraphFile: binio.FileRef{Size: 20, SHA256: graphHash},
		}},
		MetadataRef: binio.FileRef{Size: 30, SHA256: sstaHash},
	}, limits)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(seed)
	f.Add([]byte("SMAN"))
	f.Fuzz(func(t *testing.T, data []byte) {
		decoded, err := Decode(data, limits)
		if err != nil {
			return
		}
		encoded, _, err := Encode(decoded, limits)
		if err != nil {
			t.Fatalf("Encode(decoded): %v", err)
		}
		roundTrip, err := Decode(encoded, limits)
		if err != nil || !reflect.DeepEqual(roundTrip, decoded) {
			t.Fatalf("manifest round trip = %+v, %v; want %+v", roundTrip, err, decoded)
		}
	})
}
