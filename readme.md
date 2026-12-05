# Fast Turtle Search Engine

Reusable full-text search library for Go.

It provides:

- mutable in-memory search via `pkg/fts`
- built-in indexes in `pkg/index/slicedradix`, `pkg/index/hamt`, and `pkg/index/flat`
- query-string, phrase, boolean, field-scoped, and prefix search
- optional pipelines, stemming, and language presets via `pkg/textproc` and `pkg/ftspreset`
- mutable snapshots and sealed read-only segments via `pkg/fts/persistence`
- chunk-aware dense-vector search via `pkg/vector` and `pkg/semantic/index`
- immutable semantic generations via `pkg/semantic/persistence`
- per-request diagnostics and aggregated search stats via `pkg/ftsstats`

## Public API Surface

For external integrations, prefer these public packages:

- `pkg/document` - document IDs, fields and input shared by lexical and semantic search
- `pkg/fts` - lexical engine and query API
- `pkg/index/slicedradix` - exact, positional, and prefix index
- `pkg/index/hamt` - exact and positional index
- `pkg/index/flat` - pointer-light exact, positional, and prefix index for high-cardinality data
- `fts.WordKeys` - default token-to-key generator
- `pkg/fts/persistence` - recommended snapshot and segment persistence API
- `pkg/posting` - storage-neutral ordinals, iterators, traversal, and export contracts
- `pkg/ftse` - low-level FTSE sealed segment reader and writer
- `pkg/presence` - optional ordinal-only FPR1 presence index
- `pkg/segmentbundle` - stream/blob bundle API
- `pkg/textproc` - tokenizers and filters
- `pkg/ftspreset` - ready-to-use pipeline presets
- `pkg/filter` - bloom, cuckoo, and ribbon filters
- `pkg/ftsstats` - aggregated search observability
- `pkg/vector` - dense-vector metrics, search contracts, and immutable result filters
- `pkg/vector/store` - build dense rows with `Mutable`; `Seal` transfers the backing storage to `Dense`
- `pkg/vector/hnsw` - deterministic HNSW construction and immutable approximate search
- `pkg/embedding` - provider-neutral embedding clients and transformations
- `pkg/embedding/ollama` - Ollama `/api/embed` transport
- `pkg/semantic/index` - in-memory, chunk-aware semantic index
- `pkg/semantic/service` - document encoding and model-backed semantic search
- `pkg/semantic/persistence` - generation-based persistence for committed semantic index states

## Architecture

Key imports (paths relative to `pkg/`):

```text
fts/persistence      → fts → document, posting
semantic/persistence → semantic/service, semantic/index, vector/hnsw, vector/store
semantic/service     → semantic/encoding, semantic/index, document, embedding
semantic/encoding    → document, embedding, chunk, semantic/index
semantic/index       → document, vector, vector/hnsw, vector/store
vector/hnsw          → vector/store, vector/internal/hnswgraph
```

Neither engine imports the other. `semantic/index` pairs each segment's rows and visibility mask with an immutable HNSW index. Separate codecs own the limits and wire formats for row metadata (SSTA), the generation manifest (SMAN) and the `CURRENT` pointer (SCUR). `internal/fsio` owns filesystem primitives and knows nothing about either engine.

**Follow a semantic operation:**

- **Commit:** [`mutation.go`](pkg/semantic/index/mutation.go) stages changes. [`commit.go`](pkg/semantic/index/commit.go) builds a candidate from the pending batch and enforces capacity. [`publication.go`](pkg/semantic/index/publication.go) validates the candidate, runs `BeforePublish` if supplied, and publishes one immutable view. Searches already using the previous view can finish on it.
- **Search:** A model-backed service encodes text or a structured document; a raw index accepts query vectors directly. On one committed view, HNSW retrieves live chunks under the query budget, then the index groups them by document. The HNSW result heap keeps only the best accepted candidates, separate from the traversal frontier; batched distance evaluation scores up to four neighbors together.
- **Save:** [`save.go`](pkg/semantic/persistence/save.go) takes a committed snapshot and checks the expected generation under the root lock. [`segment_write.go`](pkg/semantic/persistence/segment_write.go) writes new objects or verifies reusable ones. After installing the manifest and metadata, persistence atomically replaces `CURRENT` and syncs the root. [`withLockedDirectory`](pkg/semantic/persistence/lock.go) keeps validation, lock release and post-replacement error handling consistent. A failure after replacement can return `ErrIndeterminate`; use `Load` to resolve the disk state.
- **Load:** [`load.go`](pkg/semantic/persistence/load.go) follows `CURRENT`, validates the manifest, resource budget and optional model contract, then reads each segment's vectors and bound graph. `index.Restore` reconstructs a searchable in-memory index. Streaming avoids an extra full-file buffer; the restored segments still reside in RAM.
- **Compact:** [`index/compaction.go`](pkg/semantic/index/compaction.go) rebuilds the selected contiguous segments from live rows and preserves their vector IDs. With `CompactAndSave`, searches keep using the previous view while the candidate is built and saved. [`Prune`](pkg/semantic/persistence/prune.go) is a separate operation: it deletes a segment object only when no retained generation references it.

Search entry points are in [`search.go`](pkg/semantic/index/search.go); [`view.go`](pkg/semantic/index/view.go) owns the immutable view, and [`snapshot.go`](pkg/semantic/index/snapshot.go) handles snapshot creation and restore. For generation publication and rollback, follow [`current.go`](pkg/semantic/persistence/current.go).

## Requirements

- Go `1.25+`

## Install

```bash
go get github.com/dariasmyr/fts-engine/v2@latest
```

See [`MIGRATION.md`](MIGRATION.md) when upgrading from v1.

## Quickstart

```go
package main

import (
	"context"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/index/slicedradix"
)

func main() {
	engine := fts.New(slicedradix.New(), fts.WordKeys)

	_ = engine.Index(context.Background(), document.Document{ID: "doc-1", Fields: map[string]document.FieldData{document.DefaultField: {Value: "Wikipedia: Rosa is a French hotel barge"}}})
	_ = engine.Index(context.Background(), document.Document{ID: "doc-2", Fields: map[string]document.FieldData{document.DefaultField: {Value: "Rosa runs hotel operations in France"}}})

	res, err := engine.SearchText(context.Background(), "french hotel", fts.SearchOptions{
		MaxResults: 10,
	})
	if err != nil {
		panic(err)
	}

	fmt.Printf("results=%d\n", res.TotalResultsCount)
	for _, item := range res.Results {
		fmt.Printf("id=%s unique=%d total=%d\n", item.ID, item.UniqueMatches, item.TotalMatches)
	}
}
```

Notes:

- `fts.New(...)` creates a single-field service backed by `document.DefaultField`
- in practice that means the regular single-field index uses the field name `_default`
- if you do not set a pipeline, the default behavior is alphanumeric tokenization plus lowercasing
- add `fts.WithScorer(fts.BM25())` or `fts.WithScorer(fts.TFIDF())` when you want score-based ranking

## Semantic Search

`pkg/semantic/index` owns the vector index and request-local search configuration.
`pkg/semantic/service` adds document encoding and model-backed text search, while
`pkg/semantic/encoding` contains the reusable input adapter.

Embedding providers implement the provider-neutral `embedding.Client` interface.
Every client is permanently bound to one validated `embedding.Model`; custom
functions can be adapted with `embedding.NewClient`. `service.New` creates the
document and query paths and applies model prefixes. `service.Config` combines
the immutable index contract with the immutable model pipeline contract:

```go
config, err := service.DefaultConfig(client.Model())
if err != nil {
	return err
}
semanticService, err := service.New(client, config)
if err != nil {
	return err
}
```

Index capacity, ingestion, search ceilings, and defaults live under
`index.Config.Operational`. The built-in model pipeline separately owns
chunking and encoding limits:

```go
config, err := service.DefaultConfig(client.Model())
if err != nil {
	return err
}
config.Index.Operational.Capacity.MaxLiveVectors = 2_000_000
config.Index.Operational.Capacity.MaxStaleVectors = 2_000_000
config.Index.Operational.Ingestion.MaxChunksPerDocument = 96
config.Index.Operational.Search = index.SearchLimits{
	MaxResults:         50,
	MaxCandidateChunks: 500,
	MaxChunksPerResult: 3,
	MaxQueryChunks:     96,
	MaxEfSearch:        500,
	MaxVisitLimit:      2_000_000,
}
config.Pipeline.Limits.MaxFields = 16
config.Pipeline.Limits.MaxSourceBytes = 1 << 20
config.Pipeline.Limits.MaxEmbeddingBytes = uint64(96 * client.Model().Dimensions * 4)
semanticService, err := service.New(client, config)
```

`service.New` owns a reproducible built-in encoding pipeline. Advanced callers
can create an index directly from `index.Config`, provide their own document and
query encoders, and bind them through `service.NewService`.

Index documents, commit pending vectors, and search them:

```go
ctx := context.Background()

if err := semanticService.AddDocument(ctx, document.Document{
	ID: "doc-1", Fields: map[string]document.FieldData{"body": {Text: "French hotel on a river"}},
}); err != nil {
	return err
}
if err := semanticService.AddDocument(ctx, document.Document{
	ID: "doc-2", Fields: map[string]document.FieldData{"body": {Text: "Boat operations in France"}},
}); err != nil {
	return err
}

// Commit makes all staged document mutations searchable.
if err := semanticService.Commit(ctx, nil); err != nil {
	return err
}

result, err := semanticService.Search(ctx, "French hotel", 10, index.QueryConfig{
	EfSearch:        64,
	VisitLimit:      10_000,
	CandidateChunks: 200,
})
if err != nil {
	return err
}
for _, hit := range result.Hits {
	fmt.Printf("doc=%s distance=%.4f\n", hit.DocID, hit.Distance)
}
```

Text queries use the same splitter as indexed documents. Short queries produce
one embedding; long queries are split into overlapping chunks automatically.

`AddDocument`, `ReplaceDocument`, and `DeleteDocument` queue mutations. They
become visible to the committed read view after `Commit`. Replacement and
deletion keep old physical rows as stale rows; search excludes them through
liveness filters. Call `semanticService.Compact(ctx, index.CompactOptions{})` to rebuild the in-memory HNSW
segments using only live rows and reclaim stale capacity.

For bounded maintenance, preview `SelectCompaction(ctx, policy)` or apply
`selection, err := semanticService.Compact(ctx, index.CompactOptions{Policy: &policy})`.
The latter selects and applies under one mutation gate. A policy can remove a
fully stale segment, merge one adjacent pair under segment pressure, or clean
one stale segment. If no pair fits `MaxRebuildRows`, a segment meeting the stale
threshold can still be cleaned within that same cap. This reclaims stale rows
without reducing the segment count. The cap limits live rows rebuilt, not time
or memory. Commit does
not run this soft policy: if its candidate exceeds `MaxSegments` or
`MaxStaleVectors`, it tries at most two partial rebuilds before a full rebuild
if necessary. The soft cap does not override those hard limits.

The runtime is HNSW-first. It does not run an exact fallback when recall is
low. Increase `EfSearch`, `VisitLimit`, or `CandidateChunks` for a more
expensive search, and compact when stale-row accumulation becomes significant.

### Low-level semantic API

Use `index.Index` directly when the application owns chunking and embedding.
Document ingestion accepts ready-to-use `index.ChunkEmbedding` values;
search accepts raw `[][]float32` query vectors. The index has no dependency on
an embedding client or text encoder:

```go
idx, err := index.New(index.Config{
	Dimensions: 768,
	Metric:     vector.MetricCosine,
	Operational: index.OperationalLimits{
		Capacity: index.CapacityLimits{
			MaxLiveVectors:  1_000_000,
			MaxStaleVectors: 1_000_000,
			MaxSegments:     16,
		},
		Ingestion: index.IngestionLimits{MaxChunksPerDocument: 64},
		Search: index.SearchLimits{
			MaxResults:         20,
			MaxCandidateChunks: 200,
			MaxChunksPerResult: 3,
			MaxQueryChunks:     64,
			MaxEfSearch:        200,
			MaxVisitLimit:      1_000_000,
		},
	},
})
if err != nil {
	return err
}

err = idx.AddDocument(ctx, "doc-1", []index.ChunkEmbedding{{
	Ref: index.Ref{
		ID: "body/chunk-000000", DocID: "doc-1", Field: "body",
		Ordinal: 0, StartByte: 0, EndByte: 24,
	},
	Embedding: documentVector,
}})
if err != nil {
	return err
}

// Add, Replace, and Delete only stage mutations.
if err := idx.Commit(ctx, nil); err != nil {
	return err
}

result, err := idx.Search(
	ctx,
	[][]float32{queryVector},
	10,
	index.QueryConfig{
		EfSearch:        64,
		VisitLimit:      10_000,
		CandidateChunks: 200,
	},
)
if err != nil {
	return err
}
for _, hit := range result.Hits {
	fmt.Printf("doc=%s distance=%.4f\n", hit.DocID, hit.Distance)
}
```

Every document chunk requires a non-empty chunk ID, document ID, field, valid
byte range, and a finite vector with exactly `index.Config.Dimensions`
components. The index copies input vectors and performs metric-specific
preparation once; callers do not need to normalize cosine vectors. Query
embeddings need only their vectors. `QueryConfig` applies to one request and
cannot exceed the frozen ceilings in `index.Config.Operational.Search`.

`Index.Config()` returns the immutable effective configuration,
`Index.Statistics()` reports current logical and physical counts, and
`Index.View()` returns the current committed immutable view. Pending mutations
are intentionally absent from search and from the view until `Commit` succeeds.
`Compact` rebuilds segments from live vectors without changing semantic IDs.

If the application wants document-level methods but still owns encoding, bind
consumer-side encoders to an index:

```go
semanticService, err := service.NewService(
	index,
	documentEncoder, // service.DocumentEncoder
	queryEncoder,    // service.QueryEncoder
)
if err != nil {
	return err
}
```

`encoding.Pipeline` is one ready-made implementation of both interfaces, but
applications may provide their own. Services assembled with `NewService` have
no persisted model pipeline: `Config()` returns `ok == false`, while
`Index().Config()` remains available for the raw index contract.

See the runnable [`semantic-commit` example](examples/client-library/semantic/publish-updates/main.go)
for commit visibility, [`semantic-index`](examples/client-library/semantic/search-precomputed-embeddings/main.go)
for direct index use, and
[`semantic-custom-encoder`](examples/client-library/semantic/custom-encoding-pipeline/main.go)
for `encoding.NewPipeline` with `service.NewService`. The
[`semantic-ollama` example](examples/client-library/semantic/help-center-search/main.go)
shows the higher-level model-backed path.

At the vector layer, `store.Dense` (`pkg/vector/store`) is the single storage implementation. It
owns a contiguous in-memory `[]float32`, validates and prepares input rows, and
supports concurrent immutable reads. `hnsw.Build` retains the dense store for
search; persistence encodes it to bytes and reconstructs the same concrete type
on load. `vector.Spec` is only a low-level validation and distance helper: it
does not store vectors or binary data. `store.Mutable` validates raw and
canonical input at ingestion, accepts compatible opaque `vector.Value` values and
immutable dense rows without rescanning their components, and seals its owned
backing array in `Seal`.

## Choosing an Index

| Index | Capabilities | When to use |
| --- | --- | --- |
| `slicedradix` | exact, positional, prefix | best default if you need prefix queries |
| `hamt` | exact, positional, prefix via term scan | use when you do not need prefix-heavy queries |
| `flat` | exact, positional, prefix via a lazy sorted term view | high-cardinality data where most terms occur in few documents, especially when building sealed segments |

Prefix queries require an index that implements `fts.PrefixIndex`. All built-in
mutable indexes support prefix queries, but with different performance profiles:
`slicedradix` performs structural prefix lookup, `hamt` scans stored terms, and
`flat` scans a lazily built sorted term view. Prefer `slicedradix` for
prefix-heavy workloads.

`flat` stores term bytes in a shared arena and keeps the first posting inline.
This reduces pointer overhead for log and telemetry datasets with many mostly
unique identifiers. Its first prefix search builds a sorted term view; exact
search does not require that initialization.

## Pipelines and Presets

Use a preset when the defaults fit your language mix:

```go
engine := fts.New(slicedradix.New(), fts.WordKeys, ftspreset.Multilingual())
```

Available presets:

- `ftspreset.English()`
- `ftspreset.Russian()`
- `ftspreset.Multilingual()`

Use `pkg/textproc` when you want an explicit pipeline:

```go
pipe, err := textproc.NewNamedPipeline(
	"custom-search",
	textproc.AlnumTokenizer{},
	textproc.LowercaseFilter{},
	textproc.MinLengthOrNumericFilter{MinLength: 2},
	textproc.EnglishStopwordFilter{},
	textproc.EnglishStemFilter{},
)
if err != nil {
	return err
}

engine := fts.New(slicedradix.New(), fts.WordKeys, fts.WithPipeline(pipe))
```

Configure field-specific pipelines with `fts.WithFieldPipelines`; other fields use
the service-level pipeline configured through `fts.WithPipeline`. Indexing and
query execution use the same configured pipeline for each field.

Use a named pipeline when its output will be persisted in a sealed segment:

```go
pipe, err := textproc.NewNamedPipeline(
	"support-events",
	textproc.AlnumTokenizer{},
	textproc.LowercaseFilter{},
)
if err != nil {
	return err
}
```

`textproc` fingerprints the tokenizer fingerprint and ordered filter fingerprints.
The pipeline name is diagnostic metadata and does not affect compatibility.
Built-in components include their effective settings, Unicode table version, and
the pinned Snowball implementation or dictionary identity. Changing a tokenizer,
filter order, component setting, or implementation identity changes the pipeline
fingerprint automatically.

Custom tokenizers and filters implement `Fingerprint() string`. Return a stable,
self-describing value such as `sha256:<64 lowercase hexadecimal characters>` that
covers every input affecting token generation. Include a unique component domain,
an internal configuration version, and all effective settings in the hashed data.
Use `fts.SHA256Fingerprint` after constructing deterministic configuration bytes.
No reflection or implementation hashing is used.

External implementations of `fts.Pipeline` construct their own
`fts.PipelineDescriptor` with a self-describing fingerprint. The engine validates
the fingerprint format and compares it exactly, but cannot prove that a custom
implementation honestly fingerprints its behavior.

Current fingerprints use the form `sha256:<digest>`. For `textproc`, the hashed
canonical stream contains the versioned pipeline domain, tokenizer fingerprint,
filter count, and filter fingerprints in execution order. Strings and counts are
length-prefixed so different component sequences cannot produce the same canonical
bytes through ambiguous concatenation.

### Observability Pipeline

`textproc.ObservabilityPipeline()` is intended for logs and other technical
text. It keeps complete technical atoms together with searchable components:

```text
10.0.0.1        -> 10.0.0.1, 10, 0, 1
io.EOF          -> io.eof, io, eof
checkout-api/v2 -> checkout-api/v2, checkout, api, v2
```

```go
engine := fts.New(
	flat.New(),
	fts.WordKeys,
	fts.WithPipeline(textproc.ObservabilityPipeline()),
)
```

The preset lowercases tokens, keeps numeric and two-character diagnostic terms,
and deliberately applies no stemming or stop-word removal. It also removes
duplicate tokens from each processed value. That makes it presence-oriented:
repeated terms do not increase term frequency, and repeated-token phrase
semantics are not preserved.

## Search API

The v2 API has two search entry points:

- `SearchText(...)` parses query-string syntax;
- `SearchQuery(...)` executes typed query AST values.

Both accept `SearchOptions` for result limits, candidate IDs, a default field,
and an optional field subset. For bag-of-words input without query syntax, pass
`TermQuery` to `SearchQuery`.

Supported query-string syntax:

- `hotel`
- `french hotel`
- `"hotel barge"`
- `+hotel -market`
- `title:hotel`
- `title:"hotel barge"`
- `bar*`
- `+(title:hotel title:french) -market`

Programmatic queries are available through the AST types in `pkg/fts` such as `TermQuery`, `PhraseQuery`, `NearPhraseQuery`, `PrefixQuery`, and `BooleanQuery`.

Candidate-aware searches use the unified options API:

```go
result, err := engine.SearchText(ctx, "postgres checkpoint", fts.SearchOptions{
	CandidateIDs: []document.ID{"event-10", "event-42"},
	MaxResults:   100,
})
```

Use `SearchQuery` with the same options for a typed query AST. A nil
`CandidateIDs` slice is unrestricted; a non-nil empty slice matches nothing.

Clients that already own an ordinal mapping and only need streamed exact-term
presence checks can bypass `Service` and `DocRegistry`:

```go
candidateCursor := posting.NewBitmapIterator(candidateWords)
err := posting.IntersectWithIterator(
	ctx,
	segmentReader,
	analyzedKeys,
	candidateCursor,
	candidateCardinality,
	func(ord posting.Ord) bool {
		// Consume the matching ordinal. Return false to stop successfully.
		return true
	},
)
```

The bitmap word slice uses little-endian bit numbering within each `uint64`:
bit `n` represents `DocOrd(n)`. It must remain immutable until the iterator is
closed. The low-level API does not tokenize, score, hide tombstones, or map
external document IDs.

Field behavior summary:

- with `fts.New(...)`, documents are indexed only into `_default`
- with `fts.NewMultiField(...)`, the service keeps a separate index per field name
- field indexes in multi-field mode are created lazily on first indexing of that field
- searching a field that has no index does not return an error; it returns zero matches

What that means for searches:

- an unscoped query on a single-field service searches only `_default`;
- an unscoped query on a multi-field service searches all existing field indexes;
- an explicit AST field or query-string field such as `title:hotel` returns no matches when that field has never been indexed;
- `SearchOptions.Fields` restricts unqualified clauses to the provided existing fields; missing fields are ignored;
- different field-specific clauses can be combined with a typed `BooleanQuery`;
- prefix search behaves the same with one extra rule: if the field exists but its index does not support prefix search, that field contributes no prefix matches
- phrase search behaves the same: if the field exists but its index does not implement `fts.PositionalIndex`, that field contributes no phrase matches

## Multi-Field Services

Use `fts.NewMultiField(...)` when documents have separate searchable fields:

```go
factory := func(string) (fts.Index, error) {
	return slicedradix.New(), nil
}

engine := fts.NewMultiField(factory, fts.WordKeys)

_ = engine.Index(context.Background(), document.Document{
	ID: "doc-1",
	Fields: map[string]document.FieldData{
		"title":    {Value: "French hotel"},
		"abstract": {Value: "Rosa runs hotel operations in France"},
	},
})

res, _ := engine.SearchQuery(
	context.Background(),
	fts.TermQuery{Field: "title", Term: "hotel"},
	fts.SearchOptions{MaxResults: 10},
)
fmt.Println(res.TotalResultsCount)
```

In this mode, you usually create one index per field through the factory. The engine calls the factory the first time a field needs to be indexed and then reuses that index for future documents in the same field.

## Rank Profiles

Use `fts.RankProfile` when fields or query types should contribute differently to
ranking. A rank profile applies multipliers on top of an existing scorer such as
BM25 or TF-IDF:

```go
engine := fts.NewMultiField(
	factory,
	fts.WordKeys,
	fts.WithRankProfile(fts.RankProfile{
		Name: "docs",
		Base: fts.BM25(),
		FieldWeights: fts.FieldWeights{
			"title":    3.0,
			"abstract": 1.0,
		},
		QueryTypeWeights: fts.QueryTypeWeights{
			Term:   1.0,
			Prefix: 0.6,
			Phrase: 4.0,
		},
	}),
)
```

The weights are relative ranking multipliers. They are not universal defaults and
they are not score thresholds. For example, `"title": 3.0` means each title match
contributes three times its base BM25/TF-IDF score. It does not mean the final
document score is capped at `3.0`.

Query type weights are also relative multipliers. They are useful for mixed
queries, where exact terms, phrases, and prefixes can compete in the same result
set.

For lower-level composition, `fts.WeightedScorer` can also be passed directly to
`fts.WithScorer(...)`.

The lower-level scorer API is still available when you want to choose a scorer
implementation directly:

```go
engine := fts.NewMultiField(
	factory,
	fts.WordKeys,
	fts.WithScorer(fts.BM25()),
)
```

## HNSW Vector Index

`pkg/vector/hnsw` provides observable deterministic construction, an immutable
packed HNSW index, and a binary graph format bound to a separate authoritative
vector file. Production search is HNSW-only; the independent exhaustive exact
search lives in the benchmark module.

`pkg/semantic/index` uses immutable HNSW segments and an explicit commit lifecycle.
Ordinary semantic search is in-memory and does not require disk persistence.

```go
config := hnsw.Config{
	Build: hnsw.BuildConfig{
		MaxNeighbors: 8, EfConstruction: 64, Seed: 1,
	},
	Search: hnsw.SearchConfig{
		EfSearch: 32, VisitLimit: 10_000,
	},
}

index, err := hnsw.Build(ctx, vectors, config) // vectors is a *store.Dense
if err != nil {
	return err
}
result, err := index.Search(ctx, query, 10, hnsw.QueryConfig{EfSearch: 64})
```

`hnsw.Build` reads vector rows in stable dense ordinal order and hides manual
graph construction. Use `index.Report()` to inspect build provenance, search
limits, graph structure, and packed storage. Run parameter sweeps with
`go run ./cmd/vector-search` from `benchmarks/`.

Use `hnsw.ReadGraph` to stream a persisted graph. `hnsw.DecodeGraph` accepts
an existing byte slice and delegates to the same reader and validation path.

## Score Explanation

Use `Explain(...)` to inspect why a specific document received its score for a
query:

```go
explanation, err := engine.Explain(context.Background(), "postgres backup", "doc-1")
if err != nil {
	panic(err)
}

fmt.Printf("id=%s matched=%t score=%.4f\n", explanation.ID, explanation.Matched, explanation.Score)
for _, c := range explanation.Contributions {
	fmt.Printf(
		"field=%s term=%s query_type=%s base=%.4f field_weight=%.2f query_type_weight=%.2f score=%.4f\n",
		c.Field,
		c.Term,
		c.QueryType,
		c.BaseScore,
		c.FieldWeight,
		c.QueryTypeWeight,
		c.Score,
	)
}
```

For weighted scoring, each contribution includes both the base BM25/TF-IDF score
and the applied field and query type weights.

## Persistence

Lexical and semantic search use separate persistence APIs. Use `pkg/fts/persistence`
for `pkg/fts` snapshots and sealed segments, and `pkg/semantic/persistence` for
immutable semantic generations.

### Lexical Persistence

| Mode | Writable after load | Recommended API | Notes |
| --- | --- | --- | --- |
| snapshot | yes | `SaveSnapshot`, `LoadSnapshot` | restores a mutable service |
| segment | no | `SaveSegment`, `LoadSegment` | restores a sealed read-only service |

Important details:

- snapshot and segment formats are different and not interchangeable
- `mmap` is available only for segments via `ftspersist.SegmentLoadOptions{Access: ftspersist.AccessMmap}`
- `pkg/ftse` is a low-level API for raw FTSE segments; prefer `pkg/fts/persistence` for filesystem persistence
- do not mutate a service while `SaveSnapshot(...)` is running; searches may continue concurrently
- do not mutate a service while `SaveSegment(ctx, ...)` is running; searches may continue concurrently, and the completed immutable generation is published atomically
- snapshots are written as one atomic bundle containing the index, state, and optional filter; legacy split index/filter snapshots remain readable
- segment persistence retains the current and immediately previous immutable generations; loaded generations are protected by leases, and unused older generations are pruned before the next generation is published
- new segment writes use FTSE v3; FTSE v2 is read-only compatibility, and FTSE v1 must be rebuilt from source data
- FTSE v3 validates lookup metadata on open and data blocks lazily; use `ftse.Reader.VerifyAll(ctx)` for eager full verification
- `pkg/segmentbundle` stores a complete sealed index as one `io.Reader`/`io.Writer` bundle
- create one `fts.SnapshotRegistry`, register built-in codecs with `ftsbuiltin.RegisterSnapshotCodecs(registry)`, and pass it through persistence options

Snapshots, filesystem segment manifests, and segment bundles store one pipeline
descriptor per indexed field. Supply matching default and field pipelines when
restoring the service:

```go
pipe := textproc.ObservabilityPipeline()
loaded, err := ftspersist.LoadSegment(
	ftspersist.SegmentPaths{Dir: "./data/segments/events"},
	fts.WordKeys,
	ftspersist.SegmentLoadOptions{
		Access: ftspersist.AccessFile,
	},
	fts.WithPipeline(pipe),
)
```

Restore validates pipeline fingerprints against the configured pipelines before
returning the service. Current snapshots and segment manifests require pipeline
and key-generator metadata; versions containing legacy analyzer metadata must be
rebuilt. Legacy bare `SHA256(name + "@" + version)` fingerprints are never
accepted or migrated because they did not record pipeline configuration.
Callers can detect this condition with
`errors.Is(err, fts.ErrPersistenceRebuildRequired)`; the demo falls back to a
fresh service so its normal indexing pass rebuilds persistence from source data.
Pipeline-bearing single snapshots use format version 5, multi-field snapshots
use version 6, filesystem segment manifests use version 5, and bundles use
version 6. Filter snapshot versions are unchanged. New raw FTSE segment writes
use v3; readers retain v2 compatibility, while v1 indexes must be rebuilt.

`AccessFile` keeps the term table resident and reads matching posting blocks from
the file. `AccessMmap` maps the segment. FTSE v3 open validates lookup metadata;
block checksums are validated before their data is returned. Callers must close
the returned loaded service.

Current working persistence examples:

- `examples/client-library/lexical/snapshot/save/main.go`
- `examples/client-library/lexical/snapshot/reopen/main.go`
- `examples/client-library/lexical/restore-snapshot-data/main.go`
- `examples/client-library/lexical/segment/export/main.go`
- `examples/client-library/lexical/segment/open-files/main.go`
- `examples/client-library/lexical/segment/open-mmap/main.go`
- `examples/client-library/lexical/stream-segment-bundle/main.go`

See `examples/client-library/README.md` for the exact run order. The load examples expect artifacts created by the corresponding save examples.

### Semantic Persistence

Create the model-bound service in memory, then save and publish the same index
snapshot:

```go
config, err := service.DefaultConfig(embeddingClient.Model())
if err != nil {
	return err
}
semanticService, err := service.New(embeddingClient, config)
if err != nil {
	return err
}

if err := semanticService.AddDocument(ctx, document); err != nil {
	return err
}
generation, err := semanticpersist.CommitAndSaveService(
	ctx,
	"./data/semantic",
	semanticService,
	semanticpersist.SaveOptions{
		ExpectedCurrentGeneration: &semanticpersist.Generation{},
	},
)
```

`CommitAndSaveService` prepares one snapshot, saves that exact snapshot, and
only then makes it searchable. The generation stores `index.Config` plus the
service-level model, chunking, prefixes, and encoding limits.
`semanticpersist.Load` with `LoadOptions.Client` restores that configuration and only requires a
matching embedding client. This returns `Loaded.Service` only; without a client,
`Load` returns `Loaded.Index` only. Model-backed `Service.Index()` returns nil.
Saving a service uses its own pipeline and rejects overrides:

```go
info, err := semanticpersist.ReadCurrentMetadata(
	ctx,
	"./data/semantic",
	semanticpersist.Limits{},
)
if err != nil {
	return err
}
fmt.Printf("generation=%d dimensions=%d model=%s\n",
	info.Generation.ID, info.IndexConfig.Dimensions, info.Pipeline.Model.ID)

loaded, err := semanticpersist.Load(
	ctx,
	"./data/semantic",
	semanticpersist.LoadOptions{Client: embeddingClient},
)
if err != nil {
	return err
}
semanticService = loaded.Service
generation = loaded.Generation
```

`ReadCurrentMetadata` validates the selected generation's metadata without an embedding
client and without opening vector or HNSW segment objects. It still reads and
decodes the complete `index-metadata.bin`, so its cost grows with the number of
stored rows and is not O(1). A later save must use the same index identity,
complete `index.Config`, pipeline configuration, and raw/model-backed mode.
Violations return `ErrIndexIdentityMismatch`,
`ErrImmutableConfigMismatch`, or `ErrPersistenceModeMismatch`; a stale token
returns `ErrStaleGeneration`. None of these errors changes `CURRENT`.

#### Raw index persistence

Raw indexes and services with external encoders use the same save functions,
with `SaveOptions.Pipeline` left nil:

```go
generation, err := semanticpersist.CommitAndSave(
	ctx,
	"./data/semantic-raw",
	index,
	semanticpersist.SaveOptions{
		ExpectedCurrentGeneration: &semanticpersist.Generation{},
	},
)
if err != nil {
	return err
}
fmt.Printf("saved generation=%d\n", generation.ID)

loaded, err := semanticpersist.Load(
	ctx,
	"./data/semantic-raw",
	semanticpersist.LoadOptions{},
)
if err != nil {
	return err
}
fmt.Printf("loaded generation=%d\n", loaded.Generation.ID)

// Encoders are application dependencies and are not serialized.
semanticService, err := service.NewService(
	loaded.Index,
	documentEncoder,
	queryEncoder,
)
if err != nil {
	return err
}
```

`CommitAndSave` prepares pending mutations, persists that exact candidate,
and publishes it in memory only after the storage commit point. `Save` accepts only
an already committed index and rejects pending mutations. Both require an
explicit `ExpectedCurrentGeneration`: write only if `CURRENT` still matches this
generation. The save operation assigns and returns the new generation ID.

For repeated saves, pass the same `*semanticpersist.ReuseCache` in
`LoadOptions.Reuse` and `SaveOptions.Reuse`. The zero value is ready to use;
do not copy it after first use. It remembers one generation. A matching root,
lineage, manifest and physical segment identity can save the cost of encoding
the segment again to establish identity. Reuse still reads and verifies the
vector and graph files on disk and still requires the expected generation.

Raw persistence stores `index.Config`, refs, vectors, liveness, `IndexVersion`, and
allocation metadata, but never stores embedding clients or custom encoders.
`IndexVersion` tracks the whole index's logical content, independently of the
on-disk `Generation` and the identity of each `SegmentID`.
`ReadCurrentMetadata` reports `HasPipeline == false` for this mode. A persistence root cannot
later be switched between raw and model-backed modes; such a save returns
`ErrPersistenceModeMismatch`.

See the runnable
[`semantic-persistence` example](examples/client-library/semantic/reopen-and-rollback/main.go)
for the model-backed save and load flow. The
[`semantic-index-persistence` example](examples/client-library/semantic/persist-precomputed-embeddings/main.go)
shows raw `Index` persistence with caller-owned embeddings.

Use `Service.Snapshot(ctx)` or `Index.Snapshot(ctx)` to inspect committed state
in memory. Both reject pending mutations. Each segment pairs its detached row
and liveness metadata with its immutable HNSW index. `Snapshot.Metadata()`
omits the physical indexes and shares the snapshot's row and liveness slices.
The optional `BeforePublish` callback on commit or compaction receives the same
snapshot type. Use it when an external operation must accept the candidate
before it becomes searchable. It runs with mutations blocked; it may search
the old view but must not mutate the index.

Durable commit and compaction save the candidate inside `BeforePublish`.
An error before `CURRENT` replacement leaves the old view searchable and
pending mutations available for retry. Once the callback accepts, the index
publishes even if the context was canceled. An indeterminate storage outcome
also accepts the matching view; the durable API returns `ErrIndeterminate`.
Use `Load` to check the active generation before retrying.

Replacement and deletion can leave stale physical vectors until compaction
or commit-time capacity enforcement reclaims them. Compaction preserves stable `VectorID` values
and removes stale rows from the new committed in-memory view. Persistence does
not delete old on-disk generations; retention and garbage collection are
separate operations. `Compact` publishes the rewritten layout in memory without
persistence I/O. Call `semanticpersist.Save`
for raw indexes or `semanticpersist.SaveService` for model-backed services
to persist that layout. A crash before that save restores the previous
layout; if the current index version was already durable, only the compaction
work is lost.

For durable maintenance, `CompactAndSave` (raw) and `CompactAndSaveService`
(model-backed) distinguish two no-ops. A manual empty selection still checks
`CURRENT` and writes a new generation without advancing the logical content
version. A policy selecting nothing returns `(Generation{}, nil)` without
checking `CURRENT` or writing anything. Keep your previous expected token in
that case.

`CommitAndSave` and `CommitAndSaveService` hold the index mutation gate through preparation, persistence,
and publication. Concurrent mutations wait, while searches continue against the
previous committed view. A stale generation or failure before replacement of
`CURRENT` leaves the candidate invisible and its mutations pending for retry.
After successful persistence, the matching view is made searchable with a
non-failing in-memory transition. `ErrIndeterminate` means `CURRENT` may already
reference the candidate; the candidate is therefore made searchable and a
subsequent `Load` determines the current generation. A loaded semantic service
owns no filesystem resources and requires no persistence cleanup. Saving always
uses file and directory `fsync` before returning successfully.

Advanced callers that manage an already committed `index.Index` directly can
use `semanticpersist.Save` and `semanticpersist.Load`.
For low-level imports, `SaveOptions.Pipeline` is a caller assertion about
vector provenance, not a check of which model produced the vectors. Likewise,
`service.Restore` is a trusted attachment that takes ownership of the supplied
index. Custom-encoder services retain their caller-owned index and save it via `Save`.
`Save` rejects pending mutations. Saving requires an explicit expected
generation. `CommitAndSave`, `Save`, `Load`, `Prune`, and `SetCurrentGeneration`
acquire a filesystem lock only for the duration of the operation; write
operations always fully sync their changes. Operation locking is supported on
Linux, macOS, and FreeBSD.

Intermediate single-segment semantic formats are rejected rather than migrated.
Semantic runtime uses HNSW-only immutable segments; exact comparison remains a
benchmark-owned `exact.Searcher` and is not a production fallback.

`Save` and `CommitAndSave` publish their newly written generation as `CURRENT`
automatically. `Load` follows that pointer and never changes it.

Use `SetCurrentGeneration` only to explicitly select an existing generation. It
fully validates that generation and its referenced objects before replacing
`CURRENT`.
Recovery is strict: if the existing `CURRENT` is corrupt, recovery returns
`ErrCorrupt` and does not publish the selected generation. It does not scan for
or automatically promote orphan generations; repairing a corrupt `CURRENT`
requires a separate administrative procedure.

### Stream Bundles

Use `pkg/segmentbundle` when the sealed index should be stored as one self-contained
blob instead of a filesystem directory. `SaveBundle` writes to any
`io.Writer`, and `LoadBundle` reads from any `io.Reader`, so the blob can be
stored in memory, a database, object storage, or a network stream:

```go
var blob bytes.Buffer
if err := segmentbundle.SaveService(&blob, service); err != nil {
	panic(err)
}

bundle, err := segmentbundle.LoadBundle(bytes.NewReader(blob.Bytes()))
if err != nil {
	panic(err)
}
restored, err := segmentbundle.RestoreService(bundle, fts.WordKeys)
```

This bundle format is separate from `ftspersist.SaveSegment`: it has no
filesystem manifest, atomic file replacement, or mmap access mode. New bundles
store a pipeline descriptor for every field and validate them during restore.
Use `fts.WithFieldPipelines` when restoring field-specific pipelines. See
`examples/client-library/lexical/stream-segment-bundle` for a complete round-trip example.

The v6 bundle format requires configuration fingerprints; bundles created by older
formats must be rebuilt.

When exporting custom `posting.Exporter` values directly, pass pipeline identities
through `segmentbundle.BundleSaveOptions{Pipelines: ...}` instead of using
`SaveService`.

## Diagnostics and Stats

Per-request diagnostics are opt-in:

```go
ctx := fts.WithDiagnostics(context.Background())
res, _ := engine.SearchText(ctx, "postgres checkpoint", fts.SearchOptions{
	MaxResults: 10,
})

fmt.Println(res.Diagnostics.LogicalQueryType)
fmt.Println(res.Diagnostics.ExecutionStrategy)
fmt.Println(res.Diagnostics.Timings.Total)
```

For aggregated observability across many requests, use `pkg/ftsstats`:

```go
stats := ftsstats.NewSearchStats(64)
stats.ObserveResult("postgres checkpoint", res, nil)
snap := stats.Snapshot()
fmt.Println(len(snap.ByStrategy))
```

Runtime diagnostics are separate from `textproc.ObservabilityPipeline()`.

## Client Examples

`examples/client-library` contains the examples that match the current public API.

- `default` - minimal in-memory usage
- `preset` - preset pipeline via `pkg/ftspreset`
- `custom-options` - custom pipeline and filter
- `flat-observability` - flat index with technical-token analysis
- `segment-pipeline-compatibility` - pipeline-compatible sealed segment restore
- `rank-profile` - multi-field ranking with weighted field scoring
- `semantic-commit` - mutable document search with explicit commit visibility
- `semantic-custom-encoder` - low-level semantic index with caller-owned encoders
- `semantic-index` - direct semantic index usage with caller-produced vectors
- `semantic-persistence` - persisted writable restart and generation update
- `snapshot-*` - mutable snapshot save and restore
- `segment-*` - sealed segment save and restore, including `mmap`

All of these examples currently build and run from repository root.

## Repository Tooling

This repository also contains project-specific tooling:

- `demo/` - demo app module
- `benchmarks/` - benchmark suite and reports

If you need those flows, use their local docs instead of treating them as the main library entry point.

## Tests

Run public-package tests:

```bash
go test ./pkg/...
```

Run all tests:

```bash
go test ./...
```

The repository uses a root `go.work` workspace. Run multi-module commands from repository root or from a submodule directory inside this workspace. The child modules also keep a local `replace ../` fallback so current Go tooling can resolve the root library module consistently during module-local commands.

Run the demo module tests:

```bash
(cd demo && go test ./...)
```

Run the benchmarks module tests:

```bash
(cd benchmarks && go test ./...)
```

After Go build/test checks pass, run repository dependency policy checks:

```bash
go run ./tools/depcheck
```

`depcheck` is a post-toolchain architecture check. It validates only the repository's stable architecture boundaries:

- `pkg/*` may depend only on `pkg/*` and root `internal/*` inside this repository, subject to package-level rules
- `examples/*` may import only public `pkg/*`
- `demo/*` may import only public `pkg/*` and `demo/internal/*`
- `benchmarks/*` may import only public `pkg/*`, `benchmarks/internal/*`, and `benchmarks/adapters/*`

The shared `internal/contextcheck` package is allowed by `depcheck` wherever Go's `internal` visibility permits it. The package itself cannot depend on other repository packages.

`depcheck` does not try to validate every possible external dependency or historical path name. Its scope is the permanent internal module and package boundary policy.

It also does not duplicate `internal` import restrictions that the Go toolchain already enforces during `go build` and `go test`.

## Acknowledgements

Special thanks to:

- [@flrdv](https://github.com/flrdv)
- [@dmedovich](https://github.com/dmedovich) 

Thank you for helping make `fts-engine` better ❤️
