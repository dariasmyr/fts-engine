package statecodec

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"reflect"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
)

func FuzzDecodeState(f *testing.F) {
	limits := testStateLimits()
	seed, _, err := EncodeState(testIndexState(f), limits)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(seed)
	f.Add([]byte("SSTA"))
	f.Fuzz(func(t *testing.T, data []byte) {
		decoded, err := DecodeState(data, limits)
		ref := binio.FileRef{Size: uint64(len(data)), SHA256: sha256.Sum256(data)}
		streamed, readErr := ReadState(t.Context(), bytes.NewReader(data), ref, limits)
		if !errors.Is(readErr, err) && !errors.Is(err, readErr) {
			// Detailed validation errors are freshly wrapped but have the same category and detail.
			if readErr == nil || err == nil || readErr.Error() != err.Error() {
				t.Fatalf("ReadState() error = %v, DecodeState() error = %v", readErr, err)
			}
		}
		if err == nil && !reflect.DeepEqual(decoded, streamed) {
			t.Fatal("streamed state differs from slice decode")
		}
		if err != nil {
			return
		}
		encoded, _, err := EncodeState(decoded, limits)
		if err != nil {
			t.Fatalf("EncodeState(decoded): %v", err)
		}
		roundTrip, err := DecodeState(encoded, limits)
		if err != nil || !reflect.DeepEqual(roundTrip, decoded) {
			t.Fatalf("state round trip failed: %v", err)
		}
	})
}
