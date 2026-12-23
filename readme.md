# Fast Turtle Search Engine

Full-text and semantic search for Go 1.25+. Use either engine independently
or share document IDs across both. The library runs in-process. Only text-to-vector
encoding needs an embedding model; you can also supply precomputed vectors.

| I want to… | Start here |
|---|---|
| Search by keyword, phrase, prefix or field | [Lexical search](#lexical-search) |
| Search documents by meaning | [Semantic search](#semantic-search) |
| Find nearest vectors without grouping by document | [HNSW example](examples/client-library/vector/nearest-neighbors/main.go) |
| Try the terminal UI or index Wikipedia | [Demo](https://github.com/tryemys/emys-demo) · [Full Wikipedia shard with 25k checkpoints](https://github.com/tryemys/emys-demo#full-wikipedia-shard-with-25k-checkpoints) |
| Connect a local embedding model | [llama.cpp adapter](integrations/llamacpp/README.md) |
| Measure speed, memory or recall | [Benchmarks](https://github.com/tryemys/emys-benchmark) |

## Quickstart

From the repository root, run either example without a server or dataset:

```sh
go run ./examples/client-library/lexical/keyword-search
go run ./examples/client-library/semantic/search-precomputed-embeddings
```

To use a local checkout from another Go module, add
`replace github.com/dariasmyr/fts-engine/v2 => /absolute/path/to/fts-engine`
to your application's `go.mod`.
Once v2 is published, install it from your application's module:

```sh
go get github.com/dariasmyr/fts-engine/v2@latest
```

## Lexical search

```go
package main

import (
	"context"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	"github.com/dariasmyr/fts-engine/v2/pkg/index/slicedradix"
)

func main() {
	ctx := context.Background()
	engine := fts.New(slicedradix.New(), fts.WordKeys)
	doc := document.Document{
		ID: "venice",
		Fields: map[string]document.FieldData{
			document.DefaultField: {Text: "Gondolas on the canals of Venice"},
		},
	}
	if err := engine.Index(ctx, doc); err != nil {
		panic(err)
	}
	result, err := engine.SearchText(ctx, "canals AND gondolas", fts.SearchOptions{MaxResults: 10})
	if err != nil {
		panic(err)
	}
	fmt.Println(result.TotalResultsCount) // 1
}
```

[`fts.New`](pkg/fts) uses a single default field, alphanumeric tokenization
and lowercasing. Use `fts.NewMultiField` for [field queries](examples/client-library/lexical/field-queries/main.go).

### Choosing an index

All three built-in indexes support exact, positional and prefix search.

| Index | When to use it |
|---|---|
| [slicedradix](pkg/index/slicedradix) | Frequent prefix queries; looks up prefixes directly. |
| [hamt](pkg/index/hamt) | Mostly exact queries; scans stored terms for prefixes. |
| [flat](pkg/index/flat) | Many rare terms, such as log IDs; builds a sorted term view on the first prefix search. |

### Queries and ranking

- `SearchText` parses syntax such as `"hotel barge"`, `title:hotel`, `bar*`
  and `+(title:hotel title:french) -market`.
- `SearchQuery` accepts typed queries: `TermQuery`, `PhraseQuery`,
  `NearPhraseQuery`, `PrefixQuery` and `BooleanQuery`. Use `TermQuery`
  for plain input without query syntax.
- Both accept `fts.SearchOptions`. `CandidateIDs: nil` is unrestricted;
  an empty non-nil slice matches nothing. See [candidate filtering](examples/client-library/lexical/filter-by-document-id/main.go).
- Add `fts.WithScorer(fts.BM25())` or `fts.WithScorer(fts.TFIDF())` for
  score-based ranking. A [rank profile](examples/client-library/lexical/weight-fields/main.go)
  weights fields and query types on top of a scorer.
- Choose a [language preset](pkg/ftspreset), build a [custom pipeline](pkg/textproc),
  or use `textproc.ObservabilityPipeline()` for technical identifiers.
  [ftsStats](pkg/ftsstats) aggregates search diagnostics.

## Semantic search

Choose the entry point based on the inputs you own:

| Input | API |
|---|---|
| Text or structured documents | [`service.New`](pkg/semantic/service) with an [`embedding.Client`](pkg/embedding) |
| Custom document and query encoders | [`service.NewWithEncoders`](examples/client-library/semantic/custom-encoding-pipeline/main.go) for an in-memory index |
| Chunk vectors and metadata | [`index.New` or `index.Create`](pkg/semantic/index) |
| Dense vectors only | [`vector`](pkg/vector) and [`hnsw`](pkg/vector/hnsw) |

Use the optional [llama.cpp module](integrations/llamacpp/README.md) or wrap
a concurrency-safe embedding function with `embedding.NewClient`. Return one
vector per text in input order. Keep the model revision, dimensions, context
and prefixes stable for the lifetime of the index.

The [encoding pipeline](pkg/semantic/encoding) splits documents into chunks.
Chunk sizes are UTF-8 bytes; the model counts tokens, including prefixes.
Each chunk produces one vector. Search retrieves live chunks from immutable
HNSW segments and groups them by document. Lower cosine distance is better.
Keep the original text to display passages using the returned byte ranges.

### Bulk indexing

Given an `embedding.Client` named `client`, a context `ctx` and a slice
`docs` of `document.Document`, the application chooses when to commit:

```go
cfg, err := service.DefaultConfig(client.Model())
if err != nil {
	return err
}
// Omit this line for an in-memory index. Use a new path for creation.
cfg.Persistence = &service.PersistenceConfig{Path: "./semantic"}
svc, err := service.New(ctx, client, cfg)
if err != nil {
	return err
}
opts := service.BatchOptions{
	Workers:       2,  // concurrent groups
	DocumentBatch: 32, // documents prepared together
	EmbedBatch:    32, // texts per request after chunking
}
for checkpoint := range slices.Chunk(docs, 25_000) {
	if err := svc.AddDocumentsParallel(ctx, checkpoint, opts); err != nil {
		return err
	}
	if err := svc.Commit(ctx); err != nil {
		return err
	}
}
```

`OnProgress` counts completed documents within a call. Workers can finish
out of order, so this count is not a resume offset. A failed batch cancels
outstanding work and waits for workers; some changes may already be staged.
Reopen the durable store and check `DocumentIDs` before resuming.

`AddDocument`, `ReplaceDocument` and `DeleteDocument` also stage changes.
Only `Commit` makes them searchable. Use `Search` for a text query and
`SearchDocument` for a structured query. See [commit visibility](examples/client-library/semantic/publish-updates/main.go).

## Persistence

### Lexical persistence

Use [`pkg/fts/persistence`](pkg/fts/persistence) for files. Register built-in
codecs with `ftsbuiltin.RegisterSnapshotCodecs` on an `fts.SnapshotRegistry`.
Keep each field's pipeline compatible on restore. Pause mutations during
save; searches can continue.

| Format | Write / open | After opening |
|---|---|---|
| Snapshot | `SaveSnapshot` / `LoadSnapshot` | Writable |
| Sealed segment | `SaveSegment` / `LoadSegment` | Read-only, file or mmap |
| [Stream bundle](pkg/segmentbundle) | `SaveService` / `LoadBundle` + `RestoreService` | Read-only, via `io.Writer` / `io.Reader` |

These formats are distinct. Segment publication retains the current and
previous generations; leases protect active readers. For low-level FTSE
access, [`Reader.VerifyAll`](pkg/ftse) checks blocks eagerly instead of on demand.

### Semantic persistence

Choose persistence at creation. `service.New` creates an empty generation
and refuses to overwrite `CURRENT`. Use `service.Open` with a matching client
on restart. For precomputed vectors use [the raw store](examples/client-library/semantic/persist-precomputed-embeddings/main.go).

- `Commit` builds a segment from pending additions. `Compact` rebuilds from
  live rows. Durable writes save the candidate before publishing it; existing
  searches can finish on the previous view. No-op writes do not check `CURRENT`.
- `Prune` removes obsolete generations and unreachable objects separately.
  Retention includes `CURRENT`. Stop writers and discard open handles before
  [rolling back to a retained generation](examples/client-library/semantic/reopen-and-rollback/main.go).
- Check errors with `errors.Is`. `ErrLocked` indicates contention.
  On `ErrStaleGeneration` or `ErrIndeterminate`, stop using the handle,
  reopen and reconcile committed IDs. An indeterminate write may already
  be visible in RAM. Never rebuild over a failed open.
- Disk vectors are Float32. Select Float32 or Int8 in RAM when creating or
  reopening. Reopening retains graph topology; rebuilding can change rankings.
  `MaxFileBytes` must cover the largest compacted file. `MaxLoadBytes` is
  a validation estimate, not an RSS cap. Semantic search does not use mmap.
- Storage requires atomic rename, directory sync and locking. Locks are
  supported on Linux, macOS, FreeBSD, Android and iOS. Windows returns
  `ErrLockUnsupported` on lock acquisition.

## Development

Browse the [example catalog](examples/client-library/README.md) or use
`go doc ./pkg/semantic/service` for package-level contracts.
To test the engine and adapter together, create a local workspace once
with `go work init . ./integrations/llamacpp` from the repository root.

```sh
go test ./... ./integrations/llamacpp/...
go run ./tools/depcheck -workspace
GOFLAGS=-tags=integration go run ./tools/depcheck -workspace
```

Run `GOWORK=off go test ./...` from any module to test it independently.
[Module CI](.github/workflows/module.yml) also checks tidy, verification,
vet, builds and races. The engine cannot depend on the adapter or applications.

## Acknowledgements

Thanks to [@flrdv](https://github.com/flrdv) and [@dmedovich](https://github.com/dmedovich).
