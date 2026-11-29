package semanticpersist

import (
	"errors"
	"fmt"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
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
		{name: "matrix corrupt", source: vector.ErrCorruptMatrixFile, want: ErrCorrupt},
		{name: "matrix unsupported version", source: vector.ErrUnsupportedMatrixFileVersion, want: ErrUnsupportedVersion},
		{name: "matrix limit exceeded", source: vector.ErrMatrixFileLimitExceeded, want: ErrLimitExceeded},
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
