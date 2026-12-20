package index

import (
	"errors"
	"strings"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

func TestQueryConfigDelegatesHNSWValidation(t *testing.T) {
	tests := []struct {
		name   string
		config QueryConfig
		detail string
	}{
		{name: "negative ef search", config: QueryConfig{EfSearch: -1}, detail: "EfSearch=-1"},
		{name: "negative visit limit", config: QueryConfig{VisitLimit: -1}, detail: "VisitLimit=-1"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := test.config.Validate()
			if !errors.Is(err, ErrInvalidQueryConfig) || !errors.Is(err, hnsw.ErrInvalidQueryConfig) ||
				!strings.Contains(err.Error(), test.detail) {
				t.Fatalf("expected index and HNSW errors for %s, got %v", test.detail, err)
			}
		})
	}
}
