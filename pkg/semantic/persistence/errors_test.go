package persistence

import (
	"errors"
	"fmt"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/store"
)

func TestMapFormatErrorTranslatesHNSWErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		source error
		want   error
	}{
		{name: "corrupt", source: hnsw.ErrCorruptGraph, want: ErrCorrupt},
		{name: "unsupported version", source: hnsw.ErrUnsupportedGraphVersion, want: ErrUnsupportedVersion},
		{name: "limit exceeded", source: hnsw.ErrGraphLimitExceeded, want: ErrLimitExceeded},
		{name: "vector file corrupt", source: store.ErrCorruptFile, want: ErrCorrupt},
		{name: "vector file unsupported version", source: store.ErrUnsupportedVersion, want: ErrUnsupportedVersion},
		{name: "vector file limit exceeded", source: store.ErrLimitExceeded, want: ErrLimitExceeded},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			if err := mapFormatError(test.source); !errors.Is(err, test.want) {
				t.Fatalf("mapFormatError(%v) = %v, want %v", test.source, err, test.want)
			}
			wrapped := fmt.Errorf("graph operation: %w", test.source)
			mapped := mapFormatError(wrapped)
			if !errors.Is(mapped, test.want) || !errors.Is(mapped, test.source) {
				t.Fatalf("mapFormatError(%v) = %v, want categories %v and %v", wrapped, mapped, test.want, test.source)
			}
		})
	}
}
