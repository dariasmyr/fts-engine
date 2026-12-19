package persistence_test

import (
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	semanticpersist "github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence"
)

func TestDefaultLimitsAcceptValidSemanticCapacity(t *testing.T) {
	t.Parallel()

	cfg := index.Config{
		Dimensions: 768,

		Operational: index.OperationalLimits{
			Capacity:  index.CapacityLimits{MaxLiveVectors: 1_000_000, MaxStaleVectors: 1_000_000, MaxSegments: 16},
			Ingestion: index.IngestionLimits{MaxChunksPerDocument: 64},
			Search:    index.SearchLimits{MaxResults: 20, MaxCandidateChunks: 200, MaxChunksPerResult: 3},
		},
	}

	if _, err := semanticpersist.Create(t.Context(), t.TempDir(), cfg, semanticpersist.CreateOptions{Limits: semanticpersist.DefaultLimits()}); err != nil {
		t.Fatalf("Create() with default persistence limits: %v", err)
	}
}
