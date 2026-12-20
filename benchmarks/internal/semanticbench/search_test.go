package semanticbench

import (
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"reflect"
	"runtime"
	"runtime/debug"
	"slices"
	"testing"
	"time"

	"github.com/dariasmyr/fts-engine/v2/benchmarks/internal/vectorsearch"
	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

var (
	maxResults = flag.Int("max-results", 20, "document limit and Recall@K depth")
	efSearch   = flag.Int("ef-search", 0, "beam per query vector and segment (0: index default)")
	visitLimit = flag.Int("visit-limit", 0, "total visits per request (0: index default)")
	rawQueries = flag.Bool("raw-queries", false, "log per-query counters and search latency in TestRecall")
)

func searchFixture(t testing.TB) (*openedArtifact, index.QueryConfig) {
	t.Helper()
	a := fixture(t, false)
	idx, d := a.store.Index(), a.data
	if *maxResults < 1 || *maxResults > len(d.Truth[0]) {
		t.Fatalf("max-results=%d, reference supports 1..%d", *maxResults, len(d.Truth[0]))
	}
	cfg := index.QueryConfig{EfSearch: *efSearch, VisitLimit: *visitLimit}
	defaults := idx.Config().Operational.SearchDefaults
	if cfg.EfSearch == 0 {
		cfg.EfSearch = defaults.EfSearch
	}
	if cfg.VisitLimit == 0 {
		cfg.VisitLimit = defaults.VisitLimit
	}
	if err := idx.ValidateSearchRequest(t.Context(), *maxResults, cfg); err != nil {
		t.Fatal(err)
	}
	t.Logf("dataset=%s model=%s@%s queries=%d stats=%+v config=%+v maxResults=%d search=%+v go=%s GOMAXPROCS=%d",
		d.Hash, d.Model, d.Revision, len(d.Queries), idx.Statistics(), idx.Config(), *maxResults, cfg, runtime.Version(), runtime.GOMAXPROCS(0))
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range info.Settings {
			switch setting.Key {
			case "vcs.revision", "vcs.modified", "GOEXPERIMENT":
				t.Logf("runner %s=%s", setting.Key, setting.Value)
			}
		}
	}
	return a, cfg
}

func matches(hits []index.DocumentHit, truth []document.ID) (int, error) {
	if len(hits) > len(truth) {
		return 0, fmt.Errorf("returned %d documents, limit %d", len(hits), len(truth))
	}
	seen := make(map[document.ID]bool, len(hits))
	n := 0
	for _, hit := range hits {
		id := hit.BestChunk.DocID
		if seen[id] {
			return 0, fmt.Errorf("duplicate document %q", id)
		}
		seen[id] = true
		if slices.Contains(truth, id) {
			n++
		}
	}
	return n, nil
}

func TestRecall(t *testing.T) {
	a, cfg := searchFixture(t)
	idx, d := a.store.Index(), a.data
	ctx := t.Context()
	k := *maxResults
	for i, q := range d.Queries {
		if _, err := idx.Search(ctx, q, k, cfg); err != nil {
			t.Fatalf("warmup query %d: %v", i, err)
		}
	}
	results := make([]index.DocumentSearchResult, len(d.Queries))
	elapsed := make([]time.Duration, len(d.Queries))
	for i, q := range d.Queries {
		start := time.Now()
		result, err := idx.Search(ctx, q, k, cfg)
		elapsed[i] = time.Since(start)
		if err != nil {
			t.Fatalf("query %d: %v", i, err)
		}
		results[i] = result
	}
	digest := sha256.New()
	encoder := json.NewEncoder(digest)
	var correct, searches, visits, chunks, docs, limited, returned, appliedEf int
	for i, result := range results {
		n, err := matches(result.Hits, d.Truth[i][:k])
		if err != nil {
			t.Fatalf("query %d: %v", i, err)
		}
		if err := encoder.Encode(result); err != nil {
			t.Fatal(err)
		}
		correct += n
		searches += result.HNSWSearches
		visits += result.Stats.VisitedNodes
		appliedEf = max(appliedEf, result.Stats.AppliedEfSearch)
		chunks += result.CandidateChunks
		docs += result.DistinctDocuments
		returned += len(result.Hits)
		if result.Stats.Termination == hnsw.TerminationVisitLimit {
			limited++
		}
		if *rawQueries {
			t.Logf("query=%d vectors=%d ns=%d matched=%d returned=%d searches=%d chunks=%d documents=%d stats=%+v",
				i, len(d.Queries[i]), elapsed[i], n, len(result.Hits), result.HNSWSearches, result.CandidateChunks, result.DistinctDocuments, result.Stats)
		}
	}
	p50 := vectorsearch.Percentile(elapsed, 0.50)
	p95 := vectorsearch.Percentile(elapsed, 0.95)
	p99 := vectorsearch.Percentile(elapsed, 0.99)
	total := k * len(d.Queries)
	recall := float64(correct) / float64(total)
	t.Logf("Recall@%d=%.6f (%d/%d) returned=%d searches=%d visits=%d chunks=%d documents=%d visitLimited=%d maxAppliedEf=%d results_sha256=%x",
		k, recall, correct, total, returned, searches, visits, chunks, docs, limited, appliedEf, digest.Sum(nil))
	t.Logf("warm search p50=%s p95=%s p99=%s", p50, p95, p99)
}

func TestSearchBudgets(t *testing.T) {
	for _, segments := range []int{1, 2} {
		t.Run(fmt.Sprintf("segments=%d", segments), func(t *testing.T) {
			ctx := t.Context()
			src := smallDataset(t)
			if _, err := writeDatasetManifest(ctx, src, 2); err != nil {
				t.Fatal(err)
			}
			opts := defaultBuildOptions()
			opts.Segments = segments
			dir := t.TempDir()
			if err := buildArtifact(ctx, src, dir, opts); err != nil {
				t.Fatal(err)
			}
			a, err := openArtifact(ctx, dir, "", false)
			if err != nil {
				t.Fatal(err)
			}
			d := a.data
			search := func(i, k, ef, limit int) index.DocumentSearchResult {
				t.Helper()
				cfg := index.QueryConfig{EfSearch: ef, VisitLimit: limit}
				r, err := a.store.Index().Search(ctx, d.Queries[i], k, cfg)
				if err != nil {
					t.Fatal(err)
				}
				return r
			}
			// Two closest chunks belong to a. With two segments b has its own beam.
			narrow := search(0, 2, 2, 0)
			n, err := matches(narrow.Hits, d.Truth[0])
			if err != nil || n != segments || narrow.CandidateChunks != segments+1 {
				t.Fatalf("narrow beam: %+v, matches=%d err=%v", narrow, n, err)
			}
			full := search(1, 3, 4, 0)
			first := search(1, 1, 4, 0)
			if len(full.Hits) != 3 || full.HNSWSearches != 2*segments || full.CandidateChunks != 4 ||
				full.DistinctDocuments != 3 || full.Hits[0].BestChunk.DocID != "a" || full.Hits[1].BestChunk.DocID != "c" {
				t.Fatalf("unexpected grouped results: %+v", full)
			}
			full.Hits = full.Hits[:1]
			if !reflect.DeepEqual(first, full) {
				t.Fatalf("maxResults changed search work: %+v vs %+v", first, full)
			}
			limited := search(1, 2, 4, 2)
			if limited.Stats.VisitedNodes != 2 || limited.Stats.Termination != hnsw.TerminationVisitLimit || limited.HNSWSearches != 2 {
				t.Fatalf("expected shared visit limit: %+v", limited)
			}
		})
	}
}
