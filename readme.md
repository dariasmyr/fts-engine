# Fast Turtle Search Engine

Reusable full-text search library for Go.

It provides:

- mutable in-memory search via `pkg/fts`
- built-in indexes in `pkg/index/slicedradix`, `pkg/index/hamt`, and `pkg/index/flat`
- query-string, phrase, boolean, field-scoped, and prefix search
- optional pipelines, stemming, and language presets via `pkg/textproc` and `pkg/ftspreset`
- mutable snapshots and sealed read-only segments via `pkg/fts/persistence`
- chunk-aware dense-vector search via `pkg/vector` and `pkg/semantic/index`
- immutable semantic generations via `index.Store`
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
- `pkg/vector` - cosine distance, Float32 and Int8 matrices, search contracts, and immutable result filters
- `pkg/vector/hnsw` - deterministic HNSW construction and immutable approximate search
- `pkg/embedding` - provider-neutral embedding clients and transformations
- `pkg/semantic/index` - chunk-aware semantic index and generation-based Store
- `pkg/semantic/service` - document encoding and model-backed semantic search

## Architecture

Key imports (paths relative to `pkg/`, except for root `internal/` packages):

```text
fts/persistence      → fts → document, posting
semantic/service     → semantic/encoding, semantic/index, document, embedding
semantic/encoding    → document, embedding, chunk, semantic/index
semantic/index       → document, chunk, embedding, vector, vector/hnsw, internal/fsio, internal/binio
vector/hnsw          → vector, vector/hnsw/internal/graphcodec
```

Neither engine imports the other. `semantic/index` pairs each segment's rows and visibility mask with an immutable HNSW index. Separate codecs own the limits and wire formats for [row metadata (SSTA)](pkg/semantic/index/internal/statecodec), the [generation manifest (SMAN)](pkg/semantic/index/internal/manifestcodec) and the [`CURRENT` pointer (SCUR)](pkg/semantic/index/internal/currentcodec).

The [storage package](pkg/semantic/index/internal/storage) owns the semantic directory layout, file I/O and lock acquisition. `semantic/index` controls the lock lifetime, generation selection and publication of `CURRENT`. Both use the shared filesystem primitives in `internal/fsio`.

**Follow a semantic operation:**

- **Commit:** [`mutation.go`](pkg/semantic/index/mutation.go) stages changes. [`commit.go`](pkg/semantic/index/commit.go) builds a candidate from the pending batch and enforces capacity. [`publication.go`](pkg/semantic/index/publication.go) validates it, saves through the bound store if present, then switches the immutable view. Searches already using the previous view can finish on it.
- **Search:** A model-backed service encodes text or a structured document; a raw index accepts query vectors directly. On one committed view, HNSW retrieves live chunks under the query budget, then the index groups them by document. The HNSW result heap keeps only the best accepted candidates, separate from the traversal frontier; batched distance evaluation scores up to four neighbors together.
- **Durable writes:** [`save.go`](pkg/semantic/index/save.go) checks the generation ID and manifest hash under the root lock. [`segment_write.go`](pkg/semantic/index/segment_write.go) writes new objects or verifies reusable ones. After installing metadata and the manifest, the store atomically replaces `CURRENT` and syncs the root.
- **Open:** [`store.go`](pkg/semantic/index/store.go) follows `CURRENT` and checks the requested model before [`load.go`](pkg/semantic/index/load.go) reads vectors and bound graphs. The restored segments reside in RAM.
- **Compact:** [`index/compaction.go`](pkg/semantic/index/compaction.go) rebuilds contiguous segments from live rows, preserving vector IDs. It uses the same write protocol as commit. [`Prune`](pkg/semantic/index/prune.go) separately removes obsolete generations and unreferenced objects.

Search entry points are in [`search.go`](pkg/semantic/index/search.go); [`view.go`](pkg/semantic/index/view.go) owns the immutable view, and [`snapshot.go`](pkg/semantic/index/snapshot.go) handles snapshot creation and restore. For generation publication and rollback, follow [`current.go`](pkg/semantic/index/current.go).

## Requirements

- Go `1.25+`

## Install

From a checkout, try the library without a published tag or a model server:

```bash
go run ./examples/client-library/semantic/search-precomputed-embeddings
```

Once a v2 release is published, install it from your application's module:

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

For **prepared vectors**, start directly with
[`index.New`](examples/client-library/semantic/search-precomputed-embeddings/main.go).
For **text**, supply an `embedding.Client` to the service. Use the
[optional Ollama adapter](integrations/ollama/README.md) or wrap your own
concurrency-safe function with signature `func(context.Context, []string) ([][]float32, error)`:

```go
client, err := embedding.NewClient(embedding.Model{
	ID: "support-en", Revision: "2026-01", Dimensions: 1024,
}, embedBatch) // Return one vector per input, in order.
if err != nil {
	return err
}
```

Every client is bound to one validated `embedding.Model`. `service.New` creates the
document and query paths and applies model prefixes. `service.Config` combines
the immutable index contract with the immutable model pipeline contract:

```go
config, err := service.DefaultConfig(client.Model())
if err != nil {
	return err
}
semanticService, err := service.New(ctx, client, config)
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
	MaxQueryChunks: 96,
	MaxEfSearch:    500,
	MaxVisitLimit:  2_000_000,
}
config.Pipeline.Limits.MaxFields = 16
config.Pipeline.Limits.MaxSourceBytes = 1 << 20
config.Pipeline.Limits.MaxEmbeddingBytes = uint64(96 * client.Model().Dimensions * 4)
semanticService, err := service.New(ctx, client, config)
if err != nil {
	return err
}
```

`service.New` owns a reproducible built-in encoding pipeline. Advanced callers
can create an index directly from `index.Config`, provide their own document and
query encoders, and bind them through `service.NewWithEncoders`.

Index documents, commit pending vectors, and search them:

```go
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
if err := semanticService.Commit(ctx); err != nil {
	return err
}

result, err := semanticService.Search(ctx, "French hotel", service.SearchOptions{
	MaxResults: 10,
	EfSearch:   64,
	VisitLimit: 10_000,
})
if err != nil {
	return err
}
for _, hit := range result.Hits {
	fmt.Printf("doc=%s distance=%.4f\n", hit.BestChunk.DocID, hit.BestChunkDistance)
}
```

`service.SearchOptions{}` requests up to ten documents and uses the index
defaults for search budgets. `SearchDocument`
accepts a structured query with the same options. Text queries use the same
splitter as indexed documents. Short queries produce
one embedding; long queries are split into overlapping chunks automatically.

`AddDocument`, `ReplaceDocument`, and `DeleteDocument` queue mutations. They
become visible to the committed read view after `Commit`. Replacement and
deletion keep old physical rows as stale rows; search excludes them through
liveness filters. Call `semanticService.Compact(ctx, index.CompactOptions{})` to rebuild the in-memory HNSW
segments using only live rows and reclaim stale capacity.

For bounded maintenance, use
`result, err := semanticService.Compact(ctx, index.CompactOptions{Policy: &policy})`.
Check `result.Changed` and `result.Selection`. Selection and application share
one mutation gate. Only a raw index exposes `SelectCompaction` for previews.
A policy can remove a
fully stale segment, merge one adjacent pair under segment pressure, or clean
one stale segment. If no pair fits `MaxRebuildRows`, a segment meeting the stale
threshold can still be cleaned within that same cap. This reclaims stale rows
without reducing the segment count. The cap limits live rows rebuilt, not time
or memory. Commit does
not run this soft policy: if its candidate exceeds `MaxSegments` or
`MaxStaleVectors`, it tries at most two partial rebuilds before a full rebuild
if necessary. The soft cap does not override those hard limits.

| Request option | Scope | Index ceiling |
|---|---|---|
| `EfSearch` | Level-zero beam width and maximum returned chunks per query vector per segment | `MaxEfSearch` |
| `VisitLimit` | Total node visits across all query vectors and segments | `MaxVisitLimit` |
| `MaxResults` (`maxResults` in `index.Search`) | Unique documents in the final response | No separate index ceiling |

`MaxQueryChunks` bounds the number of query vectors. Each vector searches
each live segment at most once. `EfSearch` does not limit node visits.
With one query vector, three segments and `EfSearch=200`, up to 600 chunks
can contribute to the answer. With `MaxResults=20`, the index returns the
20 closest distinct documents it finds, breaking ties by document ID.
Increasing `MaxResults` does not widen the beam or trigger retries. If the
retrieved chunks cover fewer documents, the response contains fewer hits.

`BestChunk` identifies the matching document, field and byte range.
`BestChunkDistance` is the smallest distance found for that document across
all query vectors. Read the source text from your own document store.

`result.Stats.ConfiguredEfSearch` is the requested or default width and
`result.Stats.AppliedEfSearch` the largest width used after segment-size caps.
`result.Stats.VisitedNodes` sums visits across `result.HNSWSearches` traversals.
`result.CandidateChunks` counts distinct (document, chunk) pairs and
`result.DistinctDocuments` counts documents before the final result limit.

### Low-level semantic API

Use `index.Index` directly when the application owns chunking and embedding.
Document ingestion accepts ready-to-use `index.ChunkEmbedding` values;
search accepts raw `[][]float32` query vectors. The index has no dependency on
an embedding client or text encoder:

```go
idx, err := index.New(index.Config{
	Dimensions: 768,
	Operational: index.OperationalLimits{
		Capacity: index.CapacityLimits{
			MaxLiveVectors:  1_000_000,
			MaxStaleVectors: 1_000_000,
			MaxSegments:     16,
		},
		Ingestion: index.IngestionLimits{MaxChunksPerDocument: 64},
		Search: index.SearchLimits{
			MaxQueryChunks: 64,
			MaxEfSearch:    200,
			MaxVisitLimit:  1_000_000,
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
if err := idx.Commit(ctx); err != nil {
	return err
}

result, err := idx.Search(
	ctx,
	[][]float32{queryVector},
	10,
	index.QueryConfig{
		EfSearch:   64,
		VisitLimit: 10_000,
	},
)
if err != nil {
	return err
}
for _, hit := range result.Hits {
	fmt.Printf("doc=%s distance=%.4f\n", hit.BestChunk.DocID, hit.BestChunkDistance)
}
```

Every document chunk requires a non-empty chunk ID, document ID, field, valid
byte range, and an embedding. Both stored embeddings and queries must have
exactly `index.Config.Dimensions` finite components and a nonzero norm.
Cosine is the only supported metric: the index normalizes inputs and ranks by
`1 − cosine similarity` (smaller is closer). Query embeddings need only their
vectors. `QueryConfig` applies to one request and
cannot exceed the frozen ceilings in `index.Config.Operational.Search`.

`Index.Config()` returns the immutable effective configuration,
`Index.Statistics()` reports current logical and physical counts, and
`index.Index` and `index.Store` are copyable handles. Copies share state, including
pending writes. Reassigning a handle only changes that variable; it cannot rebind
the index owned by a store. Use `index.New`, `index.Create` or `index.Open` to
obtain initialized handles.

`Index.View()` returns an independent read-only handle for `Search` and `DocumentIDs`.
Physical snapshots and restoration are internal to the engine. Pending mutations
are absent from search until the candidate is applied (see indeterminate writes below).
`Compact` rebuilds segments from live vectors without changing semantic IDs.

If the application wants document-level methods but still owns encoding, bind
consumer-side encoders to an index:

```go
semanticService, err := service.NewWithEncoders(
	idx,
	documentEncoder, // service.DocumentEncoder
	queryEncoder,    // service.QueryEncoder
)
if err != nil {
	return err
}
```

`encoding.Pipeline` is one ready-made implementation of both interfaces, but
applications may provide their own. `NewWithEncoders` accepts only memory-only
indexes. For durable custom encoding, feed prepared embeddings to a raw store.

See the runnable [`publish-updates` example](examples/client-library/semantic/publish-updates/main.go)
for commit visibility, [`search-precomputed-embeddings`](examples/client-library/semantic/search-precomputed-embeddings/main.go)
for direct index use, and
[`custom-encoding-pipeline`](examples/client-library/semantic/custom-encoding-pipeline/main.go)
for `encoding.NewPipeline` with `service.NewWithEncoders`. The
[`help-center-search` example](integrations/ollama/examples/help-center-search/main.go)
uses the optional `github.com/dariasmyr/fts-engine/integrations/ollama` module.
The engine only needs an `embedding.Client`.

**Ollama:** Use the same model revision for indexing and queries. `ollama.New`
checks the digest at startup, but `/api/embed` uses the model name or tag.
Changing what a tag points to can silently mix incompatible vectors even if
their dimensions match. To switch revisions, create a new client and rebuild
the index from the source documents.

With the built-in chunker, leave `ollama.Config.Truncate` at its default
`false`. Chunk sizes are in bytes, while the model counts tokens, including
the document or query prefix. If an input is too long, reduce the chunk size.
With `Truncate: true`, Ollama may embed only part of the text while `BestChunk`
still references the full range. The index does not store this client option.

`vector.NewSpec(dimensions)` defines the row and query dimensions for cosine
search. `vector.NewMatrix` takes that spec and constructs a
Float32 matrix (the default representation) or a per-row Int8 matrix for cosine
search. HNSW builds and searches through `vector.Matrix`. For already prepared
rows, `vector.NewFloat32MatrixFromVectors` copies each row directly into its
final storage without normalizing it again. SVEC persistence reads and writes
canonical Float32 rows.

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
See [semantic document benchmarks](benchmarks/README.md#semantic-document-search)
to run Recall@K and latency tests with a temporary or prebuilt index.

```go
config := hnsw.Config{
	Build: hnsw.BuildConfig{
		MaxNeighbors: 8, EfConstruction: 64, Seed: 1,
	},
	Search: hnsw.SearchConfig{
		EfSearch: 32, VisitLimit: 10_000,
	},
}

index, err := hnsw.Build(ctx, vectors, config) // vectors implements vector.Matrix
if err != nil {
	return err
}
result, err := index.Search(ctx, query, 10, hnsw.QueryConfig{EfSearch: 64})
```

`hnsw.Build` reads vector rows in stable dense ordinal order and hides manual
graph construction. Use `index.Report()` to inspect build provenance, search
limits, graph structure, and packed storage. Run parameter sweeps with
[`go run ./cmd/vector-search`](benchmarks/README.md#cosine-vector-search) from `benchmarks/`.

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
for `pkg/fts` snapshots and sealed segments, and `pkg/semantic/index` for
immutable semantic generations.

### Lexical Persistence

| Mode | Writable after load | Recommended API | Notes |
| --- | --- | --- | --- |
| snapshot | yes | `SaveSnapshot`, `LoadSnapshot` | restores a mutable service |
| segment | no | `SaveSegment`, `LoadSegment` | restores a sealed read-only service |

The examples below use `ftspersist` as the import alias for
`github.com/dariasmyr/fts-engine/v2/pkg/fts/persistence`.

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

Choose storage when creating the service. With `cfg.Persistence == nil` the
service stays in memory; there is no later export or attachment step. For a
new path with an existing parent, use the following with an `embedding.Client`
named `client` and a `context.Context` named `ctx`:

```go
cfg, err := service.DefaultConfig(client.Model())
if err != nil {
	return err
}
cfg.Persistence = &service.PersistenceConfig{Path: root}
svc, err := service.New(ctx, client, cfg)
if err != nil {
	return err
}
if err := svc.AddDocument(ctx, document.Document{
	ID: "hotel", Fields: map[string]document.FieldData{"body": {Text: "French hotel"}},
}); err != nil {
	return err
}
if err := svc.Commit(ctx); err != nil {
	return err
}
```

Creation writes an empty first generation and refuses to overwrite an existing
`CURRENT` (`index.ErrGenerationExists`). On restart, open the saved
pipeline with a matching client. A model mismatch fails before segment loading.

```go
svc, err := service.Open(ctx, client, service.OpenOptions{
	Path: root, Representation: vector.Int8,
})
if err != nil {
	return err
}
result, err := svc.Search(ctx, "hotel", service.SearchOptions{})
if err != nil {
	return err
}
fmt.Println(result.Hits)
```

For [precomputed embeddings](examples/client-library/semantic/persist-precomputed-embeddings/main.go),
use `index.Create(ctx, root, indexConfig, index.CreateOptions{})`
or `index.Open(ctx, root, index.OpenOptions{})`. On success, use
`store.Index()` for mutations, `Commit(ctx)`, `Compact(ctx, opts)` and search.
A raw root has no model pipeline and cannot be opened as a service. Supplying
`CreateOptions.Pipeline` asserts the provenance of every row; raw writers must
honor that contract because the index cannot infer the model from vector values.
`index.Inspect(ctx, root, index.Limits{})`
decodes row metadata without loading vectors or graphs. Its work grows with
the row count. Inspection does not confirm durability.

#### Writes and recovery

- Changed commits and compactions synchronously persist the candidate before
  making it searchable. Writers serialize; searches can finish on the old view.
  No-ops neither write a generation nor check `CURRENT`. `svc.Statistics()`
  reports committed counts, pending work and a separate storage status.
- A failure before replacing `CURRENT` keeps the old view and pending batch.
  Retry only on a ready store. `ErrLocked` signals contention; a stale writer
  (`ErrStaleGeneration`) must stop and reopen.
- On `ErrIndeterminate`, the candidate is applied in RAM and pending changes
  are cleared, but durability is uncertain. Stop using the handle, reopen
  and reconcile committed IDs before resubmitting anything. Check errors with
  `errors.Is`. Neither `Store` nor `Service` requires `Close`.
- `Open` follows `CURRENT` without promoting orphan generations. Treat a
  missing pointer separately from corruption; never rebuild over a failed open.
  `Prune` is independent of commit: its retention count includes `CURRENT`
  and follows parent links. A prune error does not undo a commit. For
  [administrative rollback](examples/client-library/semantic/reopen-and-rollback/main.go),
  stop writers, discard handles, call `RestoreGeneration` with the retained
  generation ID and manifest hash, then reopen. A corrupt `CURRENT` blocks rollback.

#### Representation and limits

The store reads SCUR v1, SMAN v7, SSTA v19, SVEC v3 and VHNG v2.
For incompatible versions, [rebuild in a new directory](MIGRATION.md#semantic-storage-migration).
Vectors on disk are always prepared Float32. `cfg.Index.Representation` at
creation and `OpenOptions.Representation` at reopen select Float32 (default)
or Int8 in RAM. Reopening retains graph topology. New and rebuilt graphs use
the active representation, so rankings can differ. Rebuilds stream old
Float32 rows from disk; searches use RAM only. There is no semantic mmap mode.

Set `Limits` on creation, open and administrative operations for large indexes.
`MaxFileBytes` must cover the largest compacted file; `MaxLoadBytes` is a
conservative validation estimate, not a cap on heap usage or process RSS.
Operation-scoped locking requires a filesystem supporting atomic rename and
directory sync. The lock is enabled on Linux, macOS, FreeBSD, Android and iOS.
On Windows, semantic storage
operations return `ErrLockUnsupported` when acquiring the lock.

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

See the [example catalog](examples/client-library/README.md) for prerequisites
and run order. From the repository root, try:

```bash
go run ./examples/client-library/lexical/keyword-search
go run ./examples/client-library/semantic/publish-updates
go run ./examples/client-library/semantic/reopen-and-rollback
```

## Repository Tooling

This repository also contains project-specific tooling:

- `demo/` - [prepare a corpus and search it without the XML dump](demo/README.md#run)
- `benchmarks/` - benchmark suite and reports
- `tools/bench/` - [offline core search benchmarks](benchmarks/README.md#core-search-benchmarks): `go run ./tools/bench -suite=lexical,semantic`

If you need those flows, use their local docs instead of treating them as the main library entry point.

## Tests

Run public-package tests:

```bash
go test ./pkg/...
```

Run all four modules' tests from the workspace root:

```bash
go test ./... ./demo/... ./benchmarks/... ./integrations/ollama/...
```

Use `GOWORK=off go test ./...` from the root to test just the library.
Until tags are published, the child modules use local `replace` directives for
the engine and, where needed, the adapter.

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
go run ./tools/depcheck                       # core only
go run ./tools/depcheck -workspace            # require all four modules
GOFLAGS=-tags=integration go run ./tools/depcheck -workspace
```

### Module CI

[Core](.github/workflows/core.yml), [Ollama](.github/workflows/ollama.yml),
[Demo](.github/workflows/demo.yml) and [Benchmarks](.github/workflows/benchmarks.yml)
use the same [matrix](.github/workflows/module.yml): Go 1.25 and stable on
Linux, stable on macOS, with race checks on Linux stable. Each runs with
`GOWORK=off` and can be dispatched manually. To reproduce the common checks
locally, run these commands from the module directory (`.`, `demo/`,
`benchmarks/` or `integrations/ollama/`):

```bash
export GOWORK=off
go mod tidy -diff
go mod verify
go test -count=1 ./...
go vet ./...
go build ./...
```

On pull requests and pushes to `master`, changes to `pkg/`, `internal/` or
root module dependencies trigger all four. Changes to `integrations/ollama/`
trigger Ollama and both consumers. Demo and benchmarks changes trigger only
their own module checks. Core examples and tools trigger Core.

[Workspace](.github/workflows/workspace.yml) always checks the combined
build, vet and import rules. It also runs the full workspace tests when
module or workspace manifests or checksums change, and on manual runs.
The module workflows use path filters, so their checks can be absent on a PR.

### Dependency policy

`depcheck` is a post-toolchain architecture check. It validates only the repository's stable architecture boundaries:

- `pkg/*` may depend only on `pkg/*` and root `internal/*` inside this repository, subject to package-level rules
- `examples/*` may import only public `pkg/*`
- `integrations/ollama` imports only `pkg/embedding` from the engine; its examples can use public engine packages
- `demo/*` may import public `pkg/*` and `demo/internal/*`; `internal/client` also imports the adapter
- `benchmarks/*` may import public `pkg/*`, `benchmarks/internal/*`, and `benchmarks/adapters/*`; only `cmd/semantic-dataset` and `cmd/semantic-live` import the adapter

Module boundaries also apply to internal and external tests. Package-level
allowlists apply to production imports. Offline benchmark commands cannot
depend on the adapter even transitively. Module CI uses the local replacements
in each `go.mod` until publication.

`depcheck` does not try to validate every possible external dependency or historical path name. Its scope is the permanent internal module and package boundary policy.

It also does not duplicate `internal` import restrictions that the Go toolchain already enforces during `go build` and `go test`.

## Acknowledgements

Special thanks to:

- [@flrdv](https://github.com/flrdv)
- [@dmedovich](https://github.com/dmedovich) 

Thank you for helping make `fts-engine` better ❤️
