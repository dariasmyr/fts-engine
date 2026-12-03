package persistence_test

import (
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	semanticpersist "github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func TestDefaultLimitsAcceptValidSemanticCapacity(t *testing.T) {
	t.Parallel()

	index, err := index.New(index.Config{
		Dimensions: 768,
		Metric:     vector.MetricCosine,
		Operational: index.OperationalLimits{
			Capacity:  index.CapacityLimits{MaxLiveVectors: 1_000_000, MaxStaleVectors: 1_000_000, MaxSegments: 16},
			Ingestion: index.IngestionLimits{MaxChunksPerDocument: 64},
			Search:    index.SearchLimits{MaxResults: 20, MaxCandidateChunks: 200, MaxChunksPerResult: 3},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := semanticpersist.Save(
		t.Context(),
		t.TempDir(),
		index,
		semanticpersist.SaveOptions{
			Limits:                    semanticpersist.DefaultLimits(),
			ExpectedCurrentGeneration: &semanticpersist.Generation{},
		},
	); err != nil {
		t.Fatalf("Save() with default persistence limits: %v", err)
	}
}
