package index

import "testing"

func TestDefaultLimitsAcceptValidSemanticCapacity(t *testing.T) {
	t.Parallel()

	cfg := Config{
		Dimensions: 768,

		Operational: OperationalLimits{
			Capacity:  CapacityLimits{MaxLiveVectors: 1_000_000, MaxStaleVectors: 1_000_000, MaxSegments: 16},
			Ingestion: IngestionLimits{MaxChunksPerDocument: 64},
			Search:    SearchLimits{MaxResults: 20, MaxCandidateChunks: 200, MaxChunksPerResult: 3},
		},
	}

	if _, err := Create(t.Context(), t.TempDir(), cfg, CreateOptions{Limits: DefaultLimits()}); err != nil {
		t.Fatalf("Create() with default persistence limits: %v", err)
	}
}
