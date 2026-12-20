# fts-engine v2.0.0 — draft release notes

Go 1.25+ · MIT · `github.com/dariasmyr/fts-engine/v2`

## New

- Search documents by text with an embedding client, or supply chunk vectors
  directly. Both paths support in-memory and persistent indexes. Writes become
  searchable on `Commit`; existing readers can finish on the previous view.
- Cosine HNSW search returns the best matching chunk per document. `EfSearch`
  applies per query vector and segment, `VisitLimit` spans the request, and
  `MaxResults` caps the final documents. Fewer results are possible.
- Persistent indexes support reopening, compaction, retention and rollback.
  Disk vectors are prepared Float32. Opening in Int8 changes the RAM
  representation without rebuilding the graph and can change rankings.

## Breaking changes

- From v1, update imports, analyzer fingerprints and options. Rebuild lexical
  snapshots, manifests and bundles from source. Earlier v2 lexical snapshots
  do not need rebuilding for the shared `pkg/document` types.
- From development builds, use `pkg/fts/persistence` for lexical storage and
  `pkg/semantic/index` for semantic storage. Bind storage at creation instead
  of saving an in-memory semantic index later. Remove per-request candidate
  limits and read `hit.BestChunk.DocID` and `hit.BestChunkDistance`.
- Semantic wire versions: SCUR 1, SMAN 7, SSTA 19, SVEC 3, VHNG 2.
  Back up incompatible stores and rebuild in a new directory.
  See [migration steps](../MIGRATION.md) and [examples](../examples/client-library/README.md).

## Correctness and recovery

- Writers check both generation ID and manifest hash before replacing
  `CURRENT`. After `index.ErrStaleGeneration` or `index.ErrIndeterminate`,
  discard the handle, reopen and reconcile before retrying. An indeterminate
  publication is already visible in RAM but may not survive a crash.
- Opening a model-backed store checks the model before loading segments.
  Keep the Ollama tag on the same revision throughout the client's lifetime:
  the digest is checked at startup, not on every embedding request.

## Limitations

Semantic search uses RAM, without mmap or disk reranking. Persistent writes
require locking, atomic rename and directory sync. Windows store locking is
unsupported. Compaction and pruning are explicit. For lexical snapshots and
segments, pause mutations during save. The semantic lifecycle does not change
lexical publication guarantees.

## Maintainer verification — not part of the public announcement

**NO-GO as of 2026-12-21.** The clean checkout tested below was
`4576fbffe3872d89a24bc4dc5a6c86b33cc904bb`, before the B4 documentation edits.
No v2 tag was present. Proposed first candidate: `v2.0.0-rc.1`.

| Check | Evidence |
|---|---|
| Workspace, including lexical regression tests, demo and benchmarks | PASS on darwin/arm64, Go 1.25.12 and 1.27.5, `GOTOOLCHAIN=local` |
| Race detector | PASS on darwin/arm64, Go 1.27.5, semantic, vector and embedding packages |
| Decoder fuzzing | PASS, 5 seconds each, two workers: CURRENT, manifest, state, vector file and graph |
| External consumer | PASS with `GOWORK=off` and local `replace`; all seven semantic examples ran, including Ollama. Public tag installation untested until publication. |
| Module hygiene | PASS `GOWORK=off go mod tidy -diff` and `GOWORK=off go mod verify` in root, demo and benchmarks |
| Hosted checks | [Three jobs passed](https://github.com/dariasmyr/fts-engine/actions/runs/50688539845) on `e853fdd` only. Linux and macOS CI for the final SHA pending. FreeBSD, Android and iOS untested. |

```sh
go test -count=1 ./... ./demo/... ./benchmarks/...
go vet ./... ./demo/... ./benchmarks/...
go run ./tools/depcheck
go build ./... ./demo/... ./benchmarks/...
go test -race -count=1 ./pkg/semantic/... ./pkg/vector/... ./pkg/embedding/...
```

### Recall smoke check

Apple M5 Pro, darwin/arm64, Go 1.27.5. One temporary Float32 segment,
25,000 documents and chunks, 768 dimensions, 256 queries, exact top 100.
`nomic-embed-text:latest` digest `0a109f422b47e3a30ba2b10eca18548e944e8a23073ee3f3e947efcf3c45e59f`.
Dataset manifest SHA-256 `19752c735835d46d97e3190f76b3ae498201462020ff1ebb9a6ad13776538349`.

```sh
GOMAXPROCS=1 GOGC=100 GOMEMLIMIT=off go test -buildvcs=true \
  ./benchmarks/internal/semanticbench -run '^TestRecall$' -count=1 -v -args \
  -dataset="$PWD/benchmarks/data/semantic/wiki-25k" -segments=1 \
  -build-repr=float32 -load-repr=float32 -m=16 -ef-construction=128 -seed=0 \
  -max-results=20 -ef-search=96 -visit-limit=1000000
```

Recall@20: 4,941/5,120 (96.50%), 372,695 visits, 24,576 candidate chunks,
zero visit-limited requests. Results SHA-256
`3522e08f8c1a241707507b35ce28c2ea2fc7c669069d278fa016a02315d54ca3`.
This checks ANN against exact neighbors, not relevance or a latency target.

### Before approval

1. Complete the [benchmark comparison](../benchmarks/README.md#semantic-document-search)
   on the full 244,014-document shard (Float32/Int8, recall, latency, heap,
   RSS and durable operations), or record an explicit owner waiver. None
   has been granted.
2. Review the complete PR scope, including earlier lexical API changes and
   historical logs in `benchmarks/results/svec-heap-baseline/`. Those logs
   predate this candidate and cannot substitute for its measurements.
3. Rerun the clean checks and hosted matrix on the final revision. Obtain
   owner approval of that SHA and scope before tagging.

Deferred: lexical lifecycle redesign, hybrid retrieval, mmap, automatic
compaction, snapshot import/export and stronger provider drift detection.
