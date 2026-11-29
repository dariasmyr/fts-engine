package ssta

import (
	"reflect"
	"testing"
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
