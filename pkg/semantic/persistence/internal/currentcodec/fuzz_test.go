package currentcodec

import (
	"crypto/sha256"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/internal/binio/record"
)

func FuzzDecode(f *testing.F) {
	limits := record.Limits{MaxFileBytes: 1 << 20}
	hash := sha256.Sum256([]byte("manifest"))
	seed, err := Encode(Current{GenerationID: 1, ManifestHash: hash}, limits)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(seed)
	f.Add([]byte("SCUR"))
	f.Fuzz(func(t *testing.T, data []byte) {
		decoded, err := Decode(data, limits)
		if err != nil {
			return
		}
		encoded, err := Encode(decoded, limits)
		if err != nil {
			t.Fatalf("Encode(decoded): %v", err)
		}
		roundTrip, err := Decode(encoded, limits)
		if err != nil || roundTrip != decoded {
			t.Fatalf("CURRENT round trip = %+v, %v; want %+v", roundTrip, err, decoded)
		}
	})
}
