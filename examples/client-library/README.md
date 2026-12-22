# Client library examples

This directory shows how to use `fts-engine` as a library from another Go project.

**Start here:** [find documents by keyword](lexical/keyword-search/main.go) or [search using precomputed vectors](semantic/search-precomputed-embeddings/main.go). All examples in this module run without a model server.

## Quick start from another repository

1. Create a new module:

```bash
mkdir my-fts-app
cd my-fts-app
go mod init example.com/my-fts-app
```

2. To try an unpublished checkout, point your application at its absolute
   path. The version below is a local placeholder resolved by `replace`:

```bash
go mod edit -replace=github.com/dariasmyr/fts-engine/v2=/absolute/path/to/fts-engine
go get github.com/dariasmyr/fts-engine/v2@v2.0.0
```

   Once v2 is published, use the public module instead (remove any local
   override with `go mod edit -dropreplace=github.com/dariasmyr/fts-engine/v2`):

```bash
go get github.com/dariasmyr/fts-engine/v2@latest
```

3. Copy one of the examples below into your project and run:

```bash
go mod tidy
go run .
```

If you want to test against local source, add a `replace` to your project's `go.mod`:

```go
replace github.com/dariasmyr/fts-engine/v2 => /absolute/path/to/fts-engine
```

## Semantic search: find a help article from a customer's question

The optional Ollama module includes [help-center search](../../integrations/ollama/examples/help-center-search/main.go). A customer asks “Can I get my
money back?” The help center describes a “refund” alongside unrelated shipping and
billing articles. The example indexes the articles, commits them, and searches the
customer's question. It prints the nearest article IDs, their text from the help
center, and the distance (smaller means closer). The embedding model determines
the ranking. See the Ollama setup below to run it.

Use `Search` for a text query and `SearchDocument` when the query itself has fields,
for example to find articles similar to an existing article. For long documents,
hits can identify the matching chunks by field and byte range, so the application
can show the relevant passage from its own source text.

The other semantic service examples run without Ollama:

- [Publish document changes](semantic/publish-updates/main.go): compare search results before and after `Commit`.
- [Resume search after a restart](semantic/reopen-and-rollback/main.go): reopen the model-backed service, compact it, then roll back to a retained generation.

If your application supplies its own embeddings or encoders:

- [Find documents using precomputed embeddings](semantic/search-precomputed-embeddings/main.go).
- [Persist and reopen a raw index without an embedding client](semantic/persist-precomputed-embeddings/main.go).
- [Split text by paragraph and wire a custom encoding pipeline](semantic/custom-encoding-pipeline/main.go).

`service.New(ctx, client, cfg)` builds in memory unless `cfg.Persistence` is
set. With a path it creates an empty first generation and refuses to overwrite
an existing index. Resume with `service.Open` and the matching model. Custom
`service.NewWithEncoders` is memory-only; store precomputed vectors through
`index.Create` and `store.Index()` instead. Both paths use `Commit(ctx)`
and `Compact(ctx, opts)`; no-op calls create no generation.

The rollback example keeps two generations, stops using the old handles,
calls `RestoreGeneration` and opens again. If a write returns
`ErrIndeterminate` or `ErrStaleGeneration`, reopen and inspect committed IDs
before deciding what to submit. Do not retry on the old handle.

## Lexical search: match words and control which documents rank first

- [Search documents in memory](lexical/keyword-search/main.go), [use a language preset](lexical/language-preset/main.go), or [configure your own text pipeline and filter](lexical/custom-pipeline/main.go).
- [Search specific fields](lexical/field-queries/main.go) or [give matches in one field more weight](lexical/weight-fields/main.go).
- [Restrict results to eligible document IDs](lexical/filter-by-document-id/main.go) supplied by your application.
- [Search observability events](lexical/search-log-events/main.go) using tokenization suited to their fields.

### Lexical persistence: reopen a writable index or serve a read-only copy

- **Continue indexing after restart:** [save a snapshot](lexical/snapshot/save/main.go), then [open it as a writable service](lexical/snapshot/reopen/main.go).
- **Serve a read-only index:** [export a sealed segment](lexical/segment/export/main.go), then [load it from files](lexical/segment/open-files/main.go) or [open it using mmap](lexical/segment/open-mmap/main.go).
- **Keep text processing compatible on restore:** [save and reopen a segment with the same pipeline](lexical/segment/restore-with-pipeline/main.go).

For integration with your own storage, [intersect matches with a candidate bitmap](lexical/intersect-candidate-bitmap/main.go), [restore a snapshot manually](lexical/restore-snapshot-data/main.go), or [stream a segment bundle](lexical/stream-segment-bundle/main.go).

## Vector search: find nearest neighbors

[Search a dense vector store with HNSW](vector/nearest-neighbors/main.go) when you need the nearest vectors without grouping them into documents or chunks.

Run from the repository root. Both commands use the same Float32 inputs and
cosine query; the flag selects the rows used to build and search the graph:

```sh
go run ./examples/client-library/vector/nearest-neighbors
go run ./examples/client-library/vector/nearest-neighbors -representation=int8
```

[Build an Int8 semantic segment in RAM](semantic/int8-segment/main.go) with
`index.New` and `Representation: vector.Int8`. No workspace or model server is
required: `go run ./examples/client-library/semantic/int8-segment`.

## Running from this repository

Run examples from repository root.

Use the directory from any example link above. For instance, to try keyword search or semantic search with ready-made vectors:

```bash
go run ./examples/client-library/lexical/keyword-search
go run ./examples/client-library/semantic/search-precomputed-embeddings
```

The [Ollama adapter](../../integrations/ollama/README.md) is a separate
Go 1.25+ module (`github.com/dariasmyr/fts-engine/integrations/ollama`).
From the workspace root with a running model:

```bash
ollama pull nomic-embed-text
OLLAMA_MODEL=nomic-embed-text:latest \
  go run ./integrations/ollama/examples/help-center-search
```

Only `Model` is required: `ollama.New(ctx, ollama.Config{Model: "bge-m3:latest"})`.
The default server is `http://localhost:11434`. The adapter discovers native
dimensions and context capacity; a positive `Dimensions` checks the expected
size. Prefixes default to empty in the adapter. The example sets both for Nomic.
The resolved digest is available through
`client.Model().Revision` and is used for semantic compatibility metadata.

Snapshot restore examples depend on files created by the snapshot save example:

```bash
go run ./examples/client-library/lexical/snapshot/save
go run ./examples/client-library/lexical/snapshot/reopen
go run ./examples/client-library/lexical/restore-snapshot-data
```

Segment restore examples depend on files created by the segment save example:

```bash
go run ./examples/client-library/lexical/segment/export
go run ./examples/client-library/lexical/segment/open-files
go run ./examples/client-library/lexical/segment/open-mmap
```

Notes:

- the lexical snapshot and segment examples use `./data/segments`; the semantic
  persistence examples use temporary directories
- snapshot restore returns a writable service
- segment restore returns a read-only service
- `mmap` applies only to segment loading
- snapshots and segment manifests store per-field pipeline fingerprints; restore them with identically configured default and field pipelines
