package semanticbench

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// Reference pairs a verified semantic-dataset export with its original texts.
type Reference struct {
	data    *dataset
	pages   []wikiPage
	queries []string
}

func LoadReference(ctx context.Context, dir, wiki, queries string) (*Reference, error) {
	d, err := loadDataset(dir, true)
	if err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(queries)
	if err != nil {
		return nil, err
	}
	if fmt.Sprintf("%x", sha256.Sum256(raw)) != d.QueryHash {
		return nil, fmt.Errorf("query file differs from reference")
	}
	r := &Reference{data: d}
	for line := range strings.Lines(string(raw)) {
		r.queries = append(r.queries, strings.TrimSpace(line))
	}
	err = visitWiki(ctx, wiki, len(d.Documents), func(page wikiPage) error {
		if page.ID != d.Documents[len(r.pages)][0].Ref.DocID {
			return fmt.Errorf("Wikipedia input differs from reference")
		}
		r.pages = append(r.pages, page)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(r.pages) == 0 || len(r.pages) != len(d.Documents) || len(r.queries) != len(d.Queries) {
		return nil, fmt.Errorf("incomplete reference inputs")
	}
	return r, nil
}

func (r *Reference) Prefixes() (string, string) {
	return r.data.DocumentPrefix, r.data.QueryPrefix
}

type Comparison struct {
	Documents, Queries, K         int
	DocumentsPerSecond, MinCosine float64
	Top1Matches, TopKOverlap      int
}

// Compare times document encoding only. Query encoding, cosine comparisons
// and exact document ranking are deliberately outside the timer.
func (r *Reference) Compare(ctx context.Context, client embedding.Client, workers, batch int) (Comparison, error) {
	var result Comparison
	ref := r.data
	if workers < 1 || batch < 1 || batch > 1024 || client.Model().Dimensions != ref.Dimensions {
		return result, fmt.Errorf("invalid workers, batch or reference dimensions")
	}
	cfg, err := service.DefaultConfig(client.Model())
	if err != nil {
		return result, err
	}
	cfg.Pipeline.Chunking = ref.Chunking
	p, err := service.NewPipeline(client, cfg)
	if err != nil {
		return result, err
	}
	got := &dataset{source: ref.source}
	for _, q := range r.queries {
		rows, err := p.EncodeQuery(ctx, q)
		if err != nil {
			return result, err
		}
		got.Queries = append(got.Queries, rows)
	}
	start := time.Now()
	got.Documents, err = service.EncodeDocumentsParallel(ctx, p, wikiDocuments(r.pages), service.BatchOptions{
		Workers: workers, EmbedBatch: batch,
	})
	if err != nil {
		return result, err
	}
	result.DocumentsPerSecond = float64(len(r.pages)) / time.Since(start).Seconds()
	result.Documents, result.Queries, result.K = len(r.pages), len(r.queries), len(ref.Truth[0])
	result.MinCosine = 1
	spec, err := vector.NewSpec(ref.Dimensions)
	if err != nil {
		return result, err
	}
	check := func(a, b []float32) error {
		d, err := spec.Distance(a, b)
		result.MinCosine = min(result.MinCosine, 1-d)
		return err
	}
	for i, doc := range got.Documents {
		if len(doc) != len(ref.Documents[i]) {
			return result, fmt.Errorf("document %d: changed chunk count", i)
		}
		for j, c := range doc {
			want := ref.Documents[i][j]
			if c.Ref != want.Ref {
				return result, fmt.Errorf("document %d: changed chunk reference", i)
			}
			if err := check(c.Embedding, want.Embedding); err != nil {
				return result, err
			}
		}
	}
	for i, query := range got.Queries {
		if len(query) != len(ref.Queries[i]) {
			return result, fmt.Errorf("query %d: changed chunk count", i)
		}
		for j, v := range query {
			if err := check(v, ref.Queries[i][j]); err != nil {
				return result, err
			}
		}
	}
	ranks, err := exactDocuments(ctx, got, result.K)
	if err != nil {
		return result, err
	}
	for i, ids := range ranks {
		if ids[0] == ref.Truth[i][0] {
			result.Top1Matches++
		}
		for _, id := range ids {
			if slices.Contains(ref.Truth[i], id) {
				result.TopKOverlap++
			}
		}
	}
	return result, nil
}
