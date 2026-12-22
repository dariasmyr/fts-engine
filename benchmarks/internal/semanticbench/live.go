package semanticbench

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"time"

	"github.com/dariasmyr/fts-engine/v2/benchmarks/internal/harness"
	"github.com/dariasmyr/fts-engine/v2/benchmarks/internal/metrics"
	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	"github.com/dariasmyr/fts-engine/v2/pkg/ftsbuiltin"
	"github.com/dariasmyr/fts-engine/v2/pkg/index/slicedradix"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/textproc"
)

type LiveOptions struct {
	Config                    service.Config
	Search                    service.SearchOptions
	Workers, Batch            int
	DocumentBatch, EmbedBatch int
	Lexical, Compact          bool
	Policy                    *index.CompactionPolicy
	ProfilePath               string
	Retain                    int
}

type LexicalReport struct {
	Documents              int
	Duration               time.Duration
	HeapBytes, HeapObjects int64
	Allocated              uint64
}

type Checkpoint struct {
	Documents, Vectors   int
	Generation           uint64
	Batch, Commit, Prune time.Duration
}

type LiveReport struct {
	Lexical                                     *LexicalReport `json:",omitempty"`
	Documents, Queries, Hits, Errors            int
	DocumentEmbed, QueryEmbed                   metrics.EmbedStats
	Checkpoints                                 []Checkpoint
	IndexTime, BatchTime, CommitTime, PruneTime time.Duration
	Allocated, HeapBytes                        uint64
	PersistedBytes                              int64
	Compact                                     *CompactReport `json:",omitempty"`
	SearchTime, SearchP50, SearchP95, SearchP99 time.Duration
}

// RunWiki loads the corpus outside the timers. A nil client selects lexical-only.
func RunWiki(ctx context.Context, path string, limit int, queries []string, client embedding.Client, opts LiveOptions) (report LiveReport, err error) {
	defer func() {
		if err != nil {
			report.Errors++
		}
	}()
	if limit < 0 || (client == nil && !opts.Lexical) {
		return report, errors.New("invalid document limit or missing engine")
	}
	if opts.DocumentBatch < 0 {
		return report, errors.New("document-batch must be non-negative")
	}
	if opts.EmbedBatch < 0 || opts.EmbedBatch > 1024 {
		return report, errors.New("embed-batch must be in [0,1024]")
	}
	if client != nil && (opts.Workers < 1 || opts.Batch < 1 || opts.Retain < 0) {
		return report, errors.New("workers and batch must be positive; retention cannot be negative")
	}
	var pages []wikiPage
	if err := visitWiki(ctx, path, limit, func(page wikiPage) error {
		pages = append(pages, page)
		return nil
	}); err != nil {
		return report, err
	}
	if opts.Lexical {
		report.Lexical = &LexicalReport{}
		if err := measureLexical(ctx, pages, report.Lexical); err != nil {
			return report, err
		}
		if client == nil {
			return report, nil
		}
	}
	measured := &metrics.EmbeddingClient{Client: client}
	svc, err := service.New(ctx, measured, opts.Config)
	if err != nil {
		return report, err
	}
	err = measureBuild(ctx, svc, pages, opts, &report)
	report.DocumentEmbed = measured.FinishPhase()
	if err != nil {
		return report, fmt.Errorf("index documents: %w", err)
	}
	if opts.Compact {
		report.Compact = &CompactReport{}
		if err := measureMaintenance(ctx, svc, opts, report.Compact); err != nil {
			return report, fmt.Errorf("compact: %w", err)
		}
	}
	var latencies []time.Duration
	for _, q := range queries {
		start := time.Now()
		result, searchErr := svc.Search(ctx, q, opts.Search)
		elapsed := time.Since(start)
		if searchErr != nil {
			err = fmt.Errorf("query %d: %w", report.Queries+1, searchErr)
			break
		}
		report.Queries++
		report.Hits += len(result.Hits)
		report.SearchTime += elapsed
		latencies = append(latencies, elapsed)
	}
	report.QueryEmbed = measured.FinishPhase()
	p := harness.Percentiles(latencies, 0.50, 0.95, 0.99)
	report.SearchP50, report.SearchP95, report.SearchP99 = p[0], p[1], p[2]
	return report, err
}

func measureLexical(ctx context.Context, pages []wikiPage, r *LexicalReport) error {
	pipeline, err := textproc.NewNamedPipeline("demo-custom", textproc.AlnumTokenizer{},
		textproc.LowercaseFilter{}, textproc.MinLengthOrNumericFilter{MinLength: 3},
		textproc.EnglishStopwordFilter{}, textproc.EnglishStemFilter{})
	if err != nil {
		return err
	}
	filter, err := ftsbuiltin.BuildFilter("ribbon", ftsbuiltin.FilterOptions{
		RibbonExpectedItems: 1_000_000, RibbonExtraCells: 250_000, RibbonWindowSize: 16, RibbonMaxAttempts: 50,
	})
	if err != nil {
		return err
	}
	svc := fts.NewMultiField(func(string) (fts.MutableIndex, error) {
		return slicedradix.New(), nil
	}, fts.WordKeys, fts.WithPipeline(pipeline), fts.WithFilter(filter))
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	start := time.Now()
	for _, page := range pages {
		fields := make(map[string]document.FieldData, 2)
		if page.Title != "" {
			fields["title"] = document.FieldData{Text: page.Title}
		}
		if page.Abstract != "" {
			fields["abstract"] = document.FieldData{Text: page.Abstract}
		}
		if err := svc.Index(ctx, document.Document{ID: page.ID, Fields: fields}); err != nil {
			return fmt.Errorf("lexical document %s: %w", page.ID, err)
		}
		r.Documents++
	}
	r.Duration = time.Since(start)
	runtime.GC()
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(svc)
	runtime.KeepAlive(pages)
	r.HeapBytes = int64(after.HeapAlloc) - int64(before.HeapAlloc)
	r.HeapObjects = int64(after.HeapObjects) - int64(before.HeapObjects)
	r.Allocated = after.TotalAlloc - before.TotalAlloc
	return nil
}

func measureBuild(ctx context.Context, svc *service.Service, pages []wikiPage, opts LiveOptions, r *LiveReport) error {
	p := opts.Config.Persistence
	var before, after runtime.MemStats
	if opts.Lexical {
		runtime.GC()
	}
	runtime.ReadMemStats(&before)
	begin := time.Now()
	for batch := range slices.Chunk(pages, opts.Batch) {
		start := time.Now()
		if err := svc.AddDocumentsParallel(ctx, wikiDocuments(batch), service.BatchOptions{
			Workers: opts.Workers, DocumentBatch: opts.DocumentBatch, EmbedBatch: opts.EmbedBatch,
		}); err != nil {
			return err
		}
		cp := Checkpoint{Batch: time.Since(start)}
		start = time.Now()
		if err := svc.Commit(ctx); err != nil {
			return err
		}
		end := time.Now()
		cp.Commit = end.Sub(start)
		r.IndexTime = end.Sub(begin)
		r.BatchTime += cp.Batch
		r.CommitTime += cp.Commit
		stats := svc.Statistics()
		cp.Documents, cp.Vectors = stats.Documents, stats.LiveVectors
		r.Documents = stats.Documents
		if p != nil {
			cp.Generation = stats.Storage.Generation.ID
			start = time.Now()
			_, err := index.Prune(ctx, p.Path, index.PruneOptions{Limits: p.Limits, RetainGenerations: max(2, opts.Retain)})
			cp.Prune = time.Since(start)
			r.PruneTime += cp.Prune
			if err != nil {
				return err
			}
		}
		r.Checkpoints = append(r.Checkpoints, cp)
	}
	runtime.ReadMemStats(&after)
	r.Allocated, r.HeapBytes = after.TotalAlloc-before.TotalAlloc, after.HeapAlloc
	if p != nil {
		size, err := directorySize(p.Path)
		r.PersistedBytes = size
		return err
	}
	return nil
}

func wikiDocuments(pages []wikiPage) []document.Document {
	docs := make([]document.Document, len(pages))
	for i, page := range pages {
		docs[i] = page.document()
	}
	return docs
}
