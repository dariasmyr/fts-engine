# Benchmarks

Run from **`benchmarks/`** on Linux or macOS with Go 1.25+ unless marked
**repository root**. Use `-h` on each command for the full flag list.

| What to measure | Entry point | Model server |
|---|---|---|
| Lexical throughput and relevance across engines | [Quick start](#quick-start) | No |
| HNSW vs exhaustive cosine search | [Vector search](#cosine-vector-search) | No |
| Changes to engine internals | [Core benchmarks](#core-search-benchmarks) | No |
| Wikipedia indexing, commits and text search | [Live indexing](#live-indexing-and-search) | Semantic modes |
| Embedding speed and top-k agreement | [Slot sweep](#configuration-sweep) | Started by the sweep |
| Document recall, latency and allocation | [Offline search](#run-search-benchmarks) | Only to generate the dataset |

## Quick start

Compare `fts-engine`, Bleve and Bluge on deterministic synthetic data:

```sh
mkdir -p results/local
go run ./cmd/bench -engines=fts-engine,bleve,bluge \
  -dataset=synthetic -synth-docs=5000 -synth-queries=500 \
  -concurrency=1 -persist=snapshot -k=10 -out=results/local/synthetic.json
```

For a larger baseline use 100,000 documents and 2,000 queries. Keep the
dataset, query count, concurrency, warmup and persistence fixed across runs.
`-out` writes JSON in addition to the summary table.

### MS MARCO

For natural-language relevance, fetch `collection.tsv`, `queries.dev.small.tsv`
and `qrels.dev.small.tsv` or point `-msmarco-dir` to an existing copy:

```sh
./scripts/fetch-msmarco.sh ./data/msmarco
go run ./cmd/bench -engines=fts-engine,bleve,bluge \
  -dataset=msmarco -msmarco-dir=./data/msmarco \
  -max-docs=100000 -max-queries=2000 -concurrency=1 -k=10
```

### Wikipedia typed queries

Use a **pages/articles** XML dump, plain, gzip or bzip2. The benchmark caches
parsed documents, generated queries and exact relevance judgments. These
measure agreement with the benchmark's query semantics, not human relevance.

```sh
mkdir -p data/wiki
curl -fL https://dumps.wikimedia.org/simplewiki/latest/simplewiki-latest-pages-articles.xml.bz2 \
  -o data/wiki/simplewiki-latest-pages-articles.xml.bz2
go run ./cmd/bench -engines=fts-engine,bleve,bluge -dataset=wiki-typed \
  -wiki-dump=data/wiki/simplewiki-latest-pages-articles.xml.bz2 \
  -wiki-cache-dir=data/wiki/wiki-typed-cache -max-docs=50000 \
  -typed-queries=200 -query-types=term,and-hh,and-hl,and-hr,or-hh,phrase,prefix \
  -concurrency=1 -k=10
```

`and-hr` intersects a frequent term with a rare one (document frequency ≥ 2).
Use `-query-types=and-hr -rare-pool=5000 -query-repeats=500` to isolate it.
Each engine builds once per run, so build metrics are shared by all query classes.

### Lexical settings and metrics

These options affect only `fts-engine`:

| Flag | Choices |
|---|---|
| `-index` | `slicedradix`, `hamt`, `flat` |
| `-scorer` | `none`, `bm25`, `tfidf` |
| `-lang` | `none`, `en`, `ru`, `multi`, `observability` (technical identifiers) |
| `-filter` | `none`, `bloom`, `cuckoo`, `ribbon` |
| `-persist` | `snapshot` (default), `segment`, `none` (RAM only) |

Compare build time, docs/s, disk size, p50/p95/p99, QPS, Recall@k, nDCG@k
and MRR. `HEAP(MB)` and `HEAP_OBJS` are retained Go heap deltas after GC,
from before opening the engine to after commit and before warmup. They exclude
build peaks, mmap, native memory and filesystem cache. For memory comparisons
run each variant in a separate process.

```sh
MSMARCO_DIR=./data/msmarco ./scripts/run-suite.sh
go run ./cmd/aggregate results/full
```

## Cosine vector search

Compare HNSW against exhaustive Float32 cosine search on held-out queries:

```sh
go run ./cmd/vector-search -datasets=clustered \
  -dimensions=32 -vectors=1000 -queries=20 -k=10 \
  -max-neighbors=8 -ef-construction=64 -ef-search=32,64 -build-seeds=1
```

## Core search benchmarks

From the **repository root**, compare in-memory fixtures without a dump.
Use `-suite=all` to include vector access, distance and workspace reuse.

```sh
go run ./tools/bench -suite=lexical,semantic -label=before
# Repeat after the change with identical settings:
go run ./tools/bench -suite=lexical,semantic -label=after
```

Each run creates `build/bench/<label>/` with raw `go test -benchmem` output
and `environment.txt`. Existing directories are never overwritten.
Defaults: `-benchtime=200ms -count=6`. Use `-benchtime=1x -count=1` for smoke tests.

## Semantic document search

For online runs, [start llama-server](../integrations/llamacpp/README.md#run)
and use a Wikipedia **Abstracts** `.xml.gz` shard. The following examples
share these variables from `benchmarks/`:

```sh
WIKI="$PWD/../demo/data/enwiki-latest-abstract1.xml.gz"
QUERIES="$PWD/internal/semanticbench/testdata/wiki-queries-v1.txt"
DATA="$PWD/data/semantic/wiki-25k"
ART="$PWD/work/semantic/wiki-25k-f32-1seg"
```

`semantic-live` and `semantic-dataset` use `-llama-url=http://127.0.0.1:8080`
by default. Set `-llama-revision` for an alias without a digest. Optional checks:
`-model=bge-m3 -dimensions=1024 -context-tokens=4096`. Set `-document-prefix`
and `-query-prefix` if required. Keep weights and alias fixed throughout.

### Live indexing and search

```sh
run=$(mktemp -d)
go run ./cmd/semantic-live -mode=lexical -wiki="$WIKI" -limit=32
go run ./cmd/semantic-live -mode=both -wiki="$WIKI" -queries="$QUERIES" \
  -workers=2 -document-batch=32 -embed-batch=32 -limit=4096 -batch=2048 \
  -store="$run/store"
```

`lexical` builds an in-memory title/abstract index without a model.
`semantic` (default) and `both` use the server. Omit `-queries` for indexing
only or `-store` for RAM. Store and profile directories must be new.

- `-workers` controls concurrency; use 1 for reproducible ingestion order.
  `-document-batch` groups documents per worker; `-embed-batch` limits texts
  per request after splitting (0 means one document per call).
- `-limit=0 -batch=25000` indexes the full shard with 25k-document commits.
  Each commit adds a segment. Account for the segment limit (default 16).
  `-int8` changes the in-memory representation used during construction.
- `-compact=policy -merge-segments=12 -stale-rows=5000 -max-rebuild-rows=50000`
  selects one [policy pass](../demo/README.md#semantic-compaction).
  `-retain=N` enables final pruning after verification. `-profiles` writes
  `cpu.pprof`, `heap.pprof` and `allocs.pprof` around compaction.

Check exit status and `Errors` first. JSON durations are nanoseconds, sizes
are bytes. `BatchTime` covers preparation, embedding and staging. `CommitTime`
includes durable publication. `IndexTime` includes intermediate pruning.
`DocumentEmbed` and `QueryEmbed` report calls, texts, bytes and latency.
Calls overlap across workers: do not sum them to estimate wall time.
`SearchTime` includes query embedding. For isolated search use `BenchmarkSearch`.

### Configuration sweep

Freeze a small reference once, optionally with a serial server
(`--parallel 1 --ctx-size 4096`). Use the same GGUF, input files and prefixes.
The sweep starts a temporary server for each trailing slot count on a free port.
`-context` is per sequence; the command multiplies it by the slot count.

```sh
REF="$PWD/work/embedding-reference"
GGUF=/path/to/bge-m3.gguf
go run ./cmd/semantic-dataset -wiki="$WIKI" -queries="$QUERIES" \
  -limit=768 -depth=10 -dataset="$REF"
go run ./cmd/semantic-sweep -gguf="$GGUF" -port=8081 -context=4096 -ubatch=4096 \
  -reference="$REF" -wiki="$WIKI" -queries="$QUERIES" \
  -workers=2 -embed-batch=32 -count=3 4 8 16 24 32 64
```

Pass `-server=/path/to/llama-server` if needed. Each JSON record reports
encoding throughput, minimum cosine, first-result matches (out of `Queries`)
and top-k overlap (out of `Queries*K`). This measures agreement before HNSW,
not absolute relevance. Both vector sets must fit in memory.

### Generate a dataset

For offline comparisons generate the vectors and exact top 100 documents
for each of the [256 queries](internal/semanticbench/testdata/wiki-queries-v1.txt)
once. Use a new destination. Keep the dataset hash fixed across variants.

```sh
go run ./cmd/semantic-dataset -wiki="$WIKI" -queries="$QUERIES" \
  -dataset="$DATA" -limit=25000 -depth=100
```

For a smoke test use `-limit=32 -depth=20`. If you already have `dataset.json`
or a prepared `artifact.json`, the remaining steps need no model or dump.

### Prepare an index

For repeated runs build once into a new directory, then verify the artifact:

```sh
go run -buildvcs=true ./cmd/semantic-prepare -dataset="$DATA" -out="$ART" \
  -segments=1 -build-repr=float32 -m=16 -ef-construction=128 -seed=0
go test ./internal/semanticbench -run '^TestArtifact$' -count=1 -v -args -artifact="$ART"
```

### Run search benchmarks

Use **absolute paths** because Go runs tests from the package directory.
For a one-off temporary build replace `-artifact="$ART"` with
`-dataset="$DATA" -segments=1 -build-repr=float32`. Choose only one source.

```sh
go test ./internal/semanticbench -run '^TestRecall$' -count=1 -cpu=1 -timeout=45m -v -args \
  -artifact="$ART" -load-repr=float32 -max-results=20 -ef-search=96 -visit-limit=1000000
go test ./internal/semanticbench -run '^$' -bench '^BenchmarkSearch$' -benchmem \
  -benchtime=2560x -count=10 -cpu=1 -timeout=45m -args \
  -artifact="$ART" -load-repr=float32 -max-results=20 -ef-search=96 -visit-limit=1000000
```

- `-build-repr` selects graph construction; `-load-repr` selects Float32
  or Int8 scoring on the same graph. `-ef-search` applies per query vector
  and segment; `-visit-limit` applies across the request.
- `TestRecall` reports Recall@K, warm latency, counters and a result hash.
  K is `-max-results` and cannot exceed `-depth`. Missing hits count as misses.
  A passing test does not enforce a minimum recall. Add `-raw-queries` for details.
- `BenchmarkSearch` excludes preparation and warmup. `2560x` makes ten passes
  over 256 queries per sample. Compare `ns/op`, `B/op` and `allocs/op`.

### Build and storage benchmarks

Measure construction from prepared vectors:

```sh
go test ./internal/semanticbench -run '^$' -bench '^BenchmarkBuild$' \
  -benchmem -benchtime=1x -cpu=1 -timeout=45m -args \
  -dataset="$DATA" -segments=1 -build-repr=float32
```

From the **repository root**, measure [store operations](../pkg/semantic/index/corpus_bench_test.go)
using the absolute path to the artifact's `store/`:

```sh
FTS_PERSISTENCE_BENCH_ROOT="$ART/store" \
  go test ./pkg/semantic/index -run '^$' -bench '^BenchmarkPersistenceCorpus$' \
  -benchmem -benchtime=1x -cpu=1 -timeout=45m
```

`heap-live-B` is live Go heap after GC; `B/op` is cumulative allocation.
Measure peak RSS in separate processes with `/usr/bin/time -v` on Linux
(KiB) or `/usr/bin/time -l` on macOS (bytes). Mutations use private copies.
Use a multi-segment artifact for `Compact`.
