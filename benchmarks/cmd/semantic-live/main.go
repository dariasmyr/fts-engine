// Command semantic-live measures one Wikipedia Abstracts indexing and search run.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"unicode/utf8"

	"github.com/dariasmyr/fts-engine/integrations/ollama"
	"github.com/dariasmyr/fts-engine/v2/benchmarks/internal/semanticbench"
	"github.com/dariasmyr/fts-engine/v2/pkg/chunk"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	var opts semanticbench.LiveOptions
	var model ollama.Config
	var policy index.CompactionPolicy
	var graph hnsw.BuildConfig
	wiki := flag.String("wiki", "", "Wikipedia Abstracts .xml.gz")
	limit := flag.Int("limit", 32, "documents (0 = whole shard)")
	mode := flag.String("mode", "semantic", "lexical, semantic or both")
	queryFile := flag.String("queries", "", "optional UTF-8 queries, one per line")
	store := flag.String("store", "", "new durable store (default: RAM)")
	int8 := flag.Bool("int8", false, "build an Int8 index")
	flag.IntVar(&graph.MaxNeighbors, "m", 16, "maximum HNSW neighbors")
	flag.IntVar(&graph.EfConstruction, "ef-construction", 128, "HNSW construction beam")
	flag.IntVar(&opts.Workers, "workers", 1, "concurrent document workers")
	flag.IntVar(&opts.Batch, "batch", 25000, "documents per Commit")
	flag.IntVar(&opts.Search.MaxResults, "k", 20, "maximum search hits")
	flag.IntVar(&opts.Search.EfSearch, "ef-search", 96, "search beam")
	compact := flag.String("compact", "off", "off, full or policy")
	flag.IntVar(&policy.MergeSegmentThreshold, "merge-segments", 0, "policy merge threshold")
	flag.IntVar(&policy.StaleRowThreshold, "stale-rows", 0, "policy stale row threshold")
	flag.IntVar(&policy.MaxRebuildRows, "max-rebuild-rows", 0, "policy rebuild limit")
	flag.IntVar(&opts.Retain, "retain", 0, "generations to keep after verified compaction (0 disables final prune)")
	flag.StringVar(&opts.ProfilePath, "profiles", "", "new directory for compaction CPU, heap and allocs profiles")
	flag.StringVar(&model.BaseURL, "ollama", "http://localhost:11434", "Ollama URL")
	flag.StringVar(&model.Model, "model", "nomic-embed-text:latest", "embedding model")
	flag.IntVar(&model.Dimensions, "dimensions", 0, "expected dimensions (0: discover)")
	applyPrefixes := semanticbench.PrefixFlags(flag.CommandLine, &model.Model, &model.DocumentPrefix, &model.QueryPrefix)
	flag.Parse()
	applyPrefixes()
	if *wiki == "" || flag.NArg() != 0 || *limit < 0 || opts.Workers < 1 || opts.Batch < 1 || opts.Retain < 0 {
		return errors.New("provide -wiki, a nonnegative limit and retention, and positive workers and batch")
	}
	switch *mode {
	case "lexical", "both":
		opts.Lexical = true
	case "semantic":
	default:
		return errors.New("expected -mode lexical, semantic or both")
	}
	switch *compact {
	case "policy":
		opts.Policy = &policy
	case "off", "full":
	default:
		return errors.New("expected -compact off, full or policy")
	}
	opts.Compact = *compact != "off"
	if (!opts.Compact && (opts.ProfilePath != "" || opts.Retain > 0)) || (opts.Retain > 0 && *store == "") {
		return errors.New("profiles require compaction; retention also requires -store")
	}
	if opts.Policy == nil && policy != (index.CompactionPolicy{}) {
		return errors.New("compaction thresholds require -compact=policy")
	}
	if policy.MergeSegmentThreshold < 0 || policy.MergeSegmentThreshold == 1 || policy.StaleRowThreshold < 0 || policy.MaxRebuildRows < 0 {
		return errors.New("invalid policy: use nonnegative thresholds and a merge threshold of zero or at least two")
	}
	if *mode == "lexical" && (*queryFile != "" || *store != "" || opts.Compact || *int8) {
		return errors.New("lexical mode measures in-memory indexing only")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var queries []string
	if *queryFile != "" {
		data, err := os.ReadFile(*queryFile)
		if err != nil {
			return err
		}
		if !utf8.Valid(data) || len(data) == 0 {
			return errors.New("expected non-empty UTF-8 query file")
		}
		for line := range strings.Lines(string(data)) {
			q := strings.TrimSpace(line)
			if q == "" {
				return fmt.Errorf("empty query on line %d", len(queries)+1)
			}
			queries = append(queries, q)
		}
	}
	var client embedding.Client
	if *mode != "lexical" {
		if err := graph.Validate(); err != nil {
			return err
		}
		if opts.Search.MaxResults < 1 || opts.Search.EfSearch < 1 {
			return errors.New("-k and -ef-search must be positive")
		}
		for _, path := range []string{*store, opts.ProfilePath} {
			if path == "" {
				continue
			}
			if _, err := os.Lstat(path); err == nil {
				return fmt.Errorf("output requires a new path: %s", path)
			} else if !os.IsNotExist(err) {
				return err
			}
		}
		c, err := ollama.New(ctx, model)
		if err != nil {
			return err
		}
		client = c
		opts.Config, err = service.DefaultConfig(c.Model())
		if err != nil {
			return err
		}
		opts.Config.Pipeline.Chunking = chunk.Config{TargetBytes: 2500, MaxBytes: 3000, OverlapBytes: 400}
		opts.Config.Index.Build = graph
		if *int8 {
			opts.Config.Index.Representation = vector.Int8
		}
		if *store != "" {
			opts.Config.Persistence = &service.PersistenceConfig{
				Path: *store, Limits: index.Limits{MaxFileBytes: 1 << 30, MaxLoadBytes: 8 << 30},
			}
		}
	}
	report, err := semanticbench.RunWiki(ctx, *wiki, *limit, queries, client, opts)
	return errors.Join(err, json.NewEncoder(os.Stdout).Encode(report))
}
