package index

import (
	"encoding/json"
	"testing"
)

// TestSearchContractFixture exercises default, truncated and exhausted searches
// on distinct cosine distances. Its output can be compared across revisions.
func TestSearchContractFixture(t *testing.T) {
	i := compactionTestIndex(t, 3)
	for _, cfg := range []QueryConfig{{}, {EfSearch: 1}, {VisitLimit: 1}} {
		result, err := i.Search(t.Context(), [][]float32{{0.25, 1}}, 1, cfg)
		if err != nil {
			t.Fatal(err)
		}
		if len(result.Hits) != 1 || result.Hits[0].BestChunk.DocID != "doc-00" {
			t.Fatalf("unexpected result: %+v", result)
		}
		out, err := json.Marshal(result)
		if err != nil {
			t.Fatal(err)
		}
		t.Log(string(out))
	}
}
