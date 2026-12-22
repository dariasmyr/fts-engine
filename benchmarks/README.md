# benchmarks

Cross-engine benchmark suite for `fts-engine`, `bleve`, and `bluge`.

For document-level HNSW recall, latency, and allocations, see
[Semantic document search](#semantic-document-search).

Run commands from **`benchmarks/`** on Linux or macOS with Go 1.25+ unless
an engine-root check is explicitly marked. `go.work` is optional: before
publication, local replacements resolve the engine and adapter in the checkout.
Use `GOWORK=off go test ./...` to verify this module alone.

Current lexical baseline:

- `-concurrency=1`
- `fts-engine -persist=snapshot`

## What It Can Run

Lexical datasets (`./cmd/bench`):

- `synthetic`: deterministic synthetic corpus
- `msmarco`: natural-language quality benchmark
- `wiki-typed`: real-data typed query benchmark

Lexical engines:

- `fts-engine`
- `bleve`
- `bluge`
- `mock`: internal-only, useful only for harness bring-up

Lexical output:

- plain-text summary table
- JSON report via `-out`

Semantic search (`go test ./internal/semanticbench`):

- `-dataset`: build and discard a temporary index
- `-artifact`: reuse a prepared index
- Go test logs and benchmark output; neither mode calls Ollama

`results/` contains local benchmark artifacts and is ignored by git. Keep
summaries in documentation or PR descriptions; attach raw output separately as
a review or CI artifact when needed.

## Cosine vector search

From `benchmarks/`, compare HNSW results against exhaustive Float32 cosine search
on a deterministic synthetic corpus with held-out queries:

```bash
go run ./cmd/vector-search -datasets=clustered \
  -dimensions=32 -vectors=1000 -queries=20 -k=10 \
  -max-neighbors=8 -ef-construction=64 -ef-search=32,64 -build-seeds=1
```

Both paths use cosine distance and normalize
nonzero vectors before scoring. The report includes recall against the exact
neighbors for each search configuration.

## Core search benchmarks

From the **engine repository root**, capture lexical and semantic search
benchmarks together. The fixtures are in memory; no Ollama or dump is needed.

```bash
go run ./tools/bench -suite=lexical,semantic -label=before
# After changing the engine, repeat with the same settings:
go run ./tools/bench -suite=lexical,semantic -label=after
```

| Suite | Coverage |
|---|---|
| `lexical` | Service, prepared Service, candidate preparation, posting AND and FTSE/FPR1 controls for 4, 100, 1000 and 5000 candidates |
| `semantic` | Segment search and grouping matching chunks by document |
| `vector` | HNSW vector access, distance calculation and workspace reuse |
| `all` (default) | All three suites, sequentially |

The runner saves raw `go test -benchmem` output in `build/bench/<label>/`.
Use `-out` to specify a new directory instead. Existing directories are never
overwritten. Without `-label`, the suite and UTC timestamp form the name.
`environment.txt` records the settings, commands, Git state and Go version
after all jobs succeed. Lexical filenames match the old candidate traversal
snapshots. Keep runs sequential and use identical settings for comparisons.

Defaults are `-benchtime=200ms -count=6`. For a quick smoke test only:

```bash
go run ./tools/bench -suite=all -benchtime=1x -count=1
```

To run individual benchmarks directly:

```bash
# Lexical: candidate filtering, preparation and posting intersections.
go test ./pkg/fts -run '^$' -bench '^Benchmark(Service(Prepared)?CandidateSelectivity|CandidateSetPreparation|BooleanAndPostingIntersect)$' -benchmem

# Semantic: HNSW segment search and grouping matching chunks by document.
go test ./pkg/semantic/index -run '^$' -bench '^Benchmark(IndexSearch|MultiChunkGroupingSearch)$' -benchmem
```

In lexical search, candidates can restrict the documents eligible for a match
(`pkg/fts/candidates.go`). In semantic search, candidates are the chunks
returned by HNSW (`pkg/semantic/index/candidates.go`). The exhaustive scan in
`internal/semanticbench/truth.go` generates reference answers for recall.

## Quick Start

Recommended synthetic baseline (heavier comparison run):

```bash
go run ./cmd/bench \
  -engines=fts-engine,bleve,bluge \
  -dataset=synthetic \
  -synth-docs=100000 \
  -synth-queries=2000 \
  -concurrency=1 \
  -persist=snapshot \
  -out=./results/local/synthetic-baseline.json \
  -k=10
```

MS MARCO run:

```bash
go run ./cmd/bench \
  -engines=fts-engine,bleve,bluge \
  -dataset=msmarco \
  -msmarco-dir=./data/msmarco \
  -max-docs=100000 \
  -max-queries=2000 \
  -concurrency=1 \
  -persist=snapshot \
  -out=./results/local/msmarco.json \
  -k=10
```

Wiki typed run:

```bash
go run ./cmd/bench \
  -engines=fts-engine,bleve,bluge \
  -dataset=wiki-typed \
  -wiki-dump=./data/wiki/simplewiki-latest-pages-articles.xml.bz2 \
  -wiki-cache-dir=./data/wiki/wiki-typed-cache \
  -max-docs=50000 \
  -typed-queries=200 \
  -query-types=term,and-hh,and-hl,and-hr,or-hh,phrase,prefix \
  -concurrency=1 \
  -persist=snapshot \
  -out=./results/local/wiki-typed.json \
  -k=10
```

Semantic Recall@20 on a [prepared Wikipedia dataset](#semantic-document-search)
without Ollama:

```bash
go test ./internal/semanticbench \
  -run '^TestRecall$' -count=1 -cpu=1 -timeout=45m -v -args \
  -dataset="$PWD/data/semantic/wiki-25k" \
  -segments=1 -build-repr=float32 -ef-search=96 -max-results=20
```

If you already have the index, skip the build:

```bash
go test ./internal/semanticbench \
  -run '^TestRecall$' -count=1 -cpu=1 -v -args \
  -artifact="$PWD/work/semantic/wiki-25k-f32-1seg" \
  -load-repr=float32 -ef-search=96 -max-results=20
```

Write lexical benchmark JSON output:

```bash
go run ./cmd/bench \
  -engines=fts-engine,bleve,bluge \
  -dataset=synthetic \
  -out=./results/local/synth.json
```

## Supported Modes

### `synthetic`

Use when you want:

- deterministic runs
- fast smoke tests
- throughput/latency comparison without external data

Required flags:

- `-dataset=synthetic`

Useful flags:

- `-synth-docs`
- `-synth-queries`
- `-words-per-doc`
- `-words-per-query`
- `-vocab-size`
- `-zipf-s`

### `msmarco`

Use when you want:

- realistic natural-language queries
- shared quality metrics across engines

Required flags:

- `-dataset=msmarco`
- `-msmarco-dir=/path/to/msmarco`

Useful flags:

- `-max-docs`
- `-max-queries`
- `-k`

Expected files inside `-msmarco-dir`:

- `collection.tsv`
- `queries.dev.small.tsv`
- `qrels.dev.small.tsv`

### `wiki-typed`

Use when you want:

- typed query classes on real data
- separate results for `term`, `and-hh`, `and-hl`, `and-hr`, `or-hh`, `phrase`, `prefix`
- benchmark-side exact semantics with generated qrels

`and-hr` intersects one high-DF term with one term from the rare tail. The rare
pool excludes one-off terms (`DF < 2`) and defaults to the last 5000 eligible
terms, producing strongly skewed posting-list sizes.

Required flags:

- `-dataset=wiki-typed`
- `-wiki-dump=/path/to/wiki.xml|wiki.xml.gz|wiki.xml.bz2`

Download the Simple English Wikipedia dump used by the examples:

```bash
mkdir -p data/wiki
curl -fL \
  https://dumps.wikimedia.org/simplewiki/latest/simplewiki-latest-pages-articles.xml.bz2 \
  -o data/wiki/simplewiki-latest-pages-articles.xml.bz2
```

`benchmarks/data/` is ignored by git, so fresh checkouts need to download the dump locally before running `wiki-typed`.

Useful flags:

- `-wiki-cache-dir`
- `-max-docs`
- `-typed-queries`
- `-query-types=term,and-hh,and-hl,and-hr,or-hh,phrase,prefix`
- `-high-skip-top`
- `-high-pool`
- `-low-pool`
- `-rare-pool`
- `-prefix-min-expand`
- `-prefix-max-expand`

Run only the high/rare intersection workload and repeat the measured query set
for a more stable latency sample:

```bash
go run ./cmd/bench \
  -engines=fts-engine \
  -dataset=wiki-typed \
  -wiki-dump=./data/wiki/simplewiki-latest-pages-articles.xml.bz2 \
  -wiki-cache-dir=./data/wiki/wiki-typed-cache \
  -max-docs=50000 \
  -typed-queries=200 \
  -query-types=and-hr \
  -rare-pool=5000 \
  -query-repeats=500 \
  -concurrency=1 \
  -persist=snapshot \
  -out=./results/local/wiki-and-hr.json \
  -k=10
```

Important notes:

- parsed docs, generated queries, and generated qrels are cached
- cache files are split into:
  - `*.docs.json`
  - `*.queries.json`
  - `*.qrels.json`
  - `*.manifest.json`
- the benchmark builds each engine index once per run, then executes all query classes on that ready index
- `BUILD(s)`, `docs/s`, `INDEX(MB)`, `HEAP(MB)`, and `HEAP_OBJS` are therefore shared across query classes for the same engine in the same run

## Semantic document search

Run these commands from **`benchmarks/`**. Use this suite to compare
document search against exact Float32 cosine neighbors. Unlike MS MARCO,
it measures how closely ANN reproduces exact search, not human relevance.

On a fresh checkout, run the self-contained tests first:

```bash
go test ./internal/semanticbench -count=1
```

No dump, model, or network service is required. `TestArtifact` and `TestRecall`
skip without an input path. Local datasets and indexes are ignored by Git.

| What you have | Where to start | Ollama |
|---|---|---|
| Wikipedia abstracts XML and query text | [Generate a dataset](#generate-a-dataset) | Required once per generation |
| A directory containing `dataset.json` | [Quick Start](#quick-start) or [Prepare an index](#prepare-an-index) | No |
| A directory containing `artifact.json` | [Run search benchmarks](#run-search-benchmarks) | No |

### Live indexing and search

The former demo experiment is now `cmd/semantic-live`. Run from **the benchmarks
module directory** with an explicit Wikipedia Abstracts shard. This command
does not need demo configuration. For general lexical comparisons across
engines, scorers and datasets use `cmd/bench` instead.

```bash
WIKI="$PWD/data/wiki/enwiki-latest-abstract1.xml.gz"
run=$(mktemp -d)
go run ./cmd/semantic-live -mode=lexical -wiki="$WIKI" -limit=32
go run ./cmd/semantic-live -mode=both -wiki="$WIKI" -limit=32 \
  -queries=internal/semanticbench/testdata/wiki-queries-v1.txt \
  -workers=2 -batch=16 -store="$run/store" \
  -compact=full -retain=2 -profiles="$run/profiles" > "$run/run.json"
```

Both `semantic-live` and `semantic-dataset` discover the native embedding size.
Use `-dimensions` to check a specific size. `-model=bge-m3:latest` uses no
prefixes. Only `nomic-embed-text` and `nomic-embed-text:latest` default to
`search_document: ` and `search_query: `. Override either independently,
including `-document-prefix=""` or `-query-prefix=""`.

`lexical` measures in-memory indexing without a model: title and abstract
fields, slicedradix, word keys, English filters and Ribbon as in the demo
example. `semantic` (default) and `both` use a running Ollama model. The
English demo profile uses 2500/3000/400 UTF-8 bytes for target/max/overlap.
Omit `-queries` for indexing only, omit `-store` for RAM. Use `-limit=0` for
the whole shard and `-batch=25000` for the original checkpoint interval.
Each batch creates a segment; keep the run within the configured segment
limit (16 by default). For reproducible ingestion order use `-workers=1`.
Use `-int8` for Int8 construction. Store and profile directories must be new.

`-compact=policy -merge-segments=12 -stale-rows=5000 -max-rebuild-rows=50000`
selects one policy pass instead of a full rebuild. A durable pass reopens and
verifies CURRENT even on a skip. `-retain=N` enables final pruning after
verification; checkpoint pruning keeps at least two generations. A heartbeat
goes to stderr during long maintenance. `-profiles` explicitly enables CPU
profiling around Compact and writes `cpu.pprof`, `heap.pprof` (after GC)
and `allocs.pprof` (cumulative process samples). No HTTP profiler is needed.

| Former demo measurement | JSON fields (durations in ns, sizes in bytes) |
|---|---|
| Lexical `runExperimentMode` | `Lexical.Documents`, `Duration` for indexing, signed post-GC `HeapBytes` and `HeapObjects` deltas, `Allocated` |
| `embedding_duration` | `BatchTime` and `Checkpoints[].Batch` include text preparation, splitting, client calls and staging |
| Client requests | `DocumentEmbed` and `QueryEmbed`: `Calls`, `Texts`, `Bytes` including prefixes, `Errors`, `ErrorTime`, `SuccessTime` and successful-call `P50/P95/P99` |
| `hnsw_duration` / `durable_commit_and_save_duration` | `CommitTime` and `Checkpoints[].Commit`; durable Commit includes publication |
| Semantic total and checkpoints | `IndexTime` from first batch through last successful Commit, including earlier checkpoint pruning; `PruneTime`, checkpoint counts and generations, `HeapBytes`, `Allocated`, `PersistedBytes` |
| Compact + save, verification, prune | `Compact.Duration`, `Verify`, `Prune`, `Total`, `Before/After`, `Result`, `Pruned`, directory sizes, heap, allocation and GC statistics |
| Text search | `Queries`, `Hits`, `SearchTime` and `SearchP50/P95/P99` include query embedding and search |

Client durations can overlap across workers. Do not add them to wall time or
subtract percentiles. The runner stops at the first failure; check exit status
and `Errors` before comparing runs. For isolated vector search use
`BenchmarkSearch` with a saved artifact.

### Generate a dataset

Set `WIKI` to a Wikipedia Abstracts `.xml.gz` shard with `doc`, `title`, `url`, and
`abstract` elements. The `wiki-typed` pages/articles `.xml.bz2` dump has a
different format. The [256 query texts](internal/semanticbench/testdata/wiki-queries-v1.txt)
are checked in.

With the Ollama server running (`ollama serve` in another terminal if needed):

```bash
ollama pull nomic-embed-text
WIKI="$PWD/data/wiki/enwiki-latest-abstract1.xml.gz"
go run ./cmd/semantic-dataset \
  -wiki="$WIKI" \
  -queries=internal/semanticbench/testdata/wiki-queries-v1.txt \
  -dataset=data/semantic/wiki-25k \
  -limit=25000 -depth=100
```

The destination must be new. The command embeds documents and queries,
computes the exact top 100 documents per query, and prints the dataset SHA-256.
Expected files: `source.json`, `chunks.jsonl`, `vectors.f32le`, `queries.f32le`,
and `dataset.json`. Keep the same dataset for all variants in a comparison.
The command resolves the model before and after embedding and rejects a
different model or revision before publishing. Keep the tag fixed throughout:
the two checks cannot detect a temporary change between them.

- Smoke run: `-limit=32 -depth=20 -dataset=data/semantic/wiki-smoke`.
- Full input shard: `-limit=0 -depth=100 -dataset=data/semantic/wiki-full`.
- For either variant, use the matching dataset and artifact paths below.

### Prepare an index

For a one-off run, use `-dataset` as in [Quick Start](#quick-start). The
test builds, reopens, and deletes its own temporary index. For repeated runs,
build once into a **new** directory:

```bash
go run -buildvcs=true ./cmd/semantic-prepare \
  -dataset=data/semantic/wiki-25k \
  -out=work/semantic/wiki-25k-f32-1seg \
  -segments=1 -build-repr=float32 -m=16 -ef-construction=128 -seed=0
```

The output contains `artifact.json`, `store/`, and `queries/`. Verify the
artifact before a series of measurements:

```bash
go test ./internal/semanticbench \
  -run '^TestArtifact$' -count=1 -v -args \
  -artifact="$PWD/work/semantic/wiki-25k-f32-1seg"
```

### Run search benchmarks

Use absolute paths because Go runs tests from the package directory.
Put Go test flags before `-args` and suite flags after it. Pass **one** of
`-dataset` and `-artifact`. The latter needs only the artifact directory,
not the source dataset or the original XML.

```bash
ART="$PWD/work/semantic/wiki-25k-f32-1seg"
go test -buildvcs=true ./internal/semanticbench \
  -run '^TestRecall$' -count=1 -cpu=1 -v -args \
  -artifact="$ART" -load-repr=float32 \
  -max-results=20 -ef-search=96 -visit-limit=1000000

go test -buildvcs=true ./internal/semanticbench \
  -run '^$' -bench '^BenchmarkSearch$' -benchmem \
  -benchtime=2560x -count=10 -cpu=1 -timeout=45m -args \
  -artifact="$ART" -load-repr=float32 \
  -max-results=20 -ef-search=96 -visit-limit=1000000
```

Useful flags:

- `-segments`: number of non-empty document batches, one commit each.
- `-build-repr=float32|int8`: representation used to build the graph.
  Build flags apply to `semantic-prepare` or `-dataset` only.
- `-load-repr=float32|int8`: open the same graph with either representation.
  Defaults to the build representation.
- `-max-results`: document limit and Recall@K depth, at most `-depth`.
- `-ef-search`: beam width per query vector and segment.
- `-visit-limit`: total node visits allowed across the request.
- `-raw-queries`: print individual timings and counters in `TestRecall`.

Output:

- `TestRecall` reports Recall@K, warm p50/p95/p99, work counters, and a
  result hash. Missing hits count as misses. A passing test does not imply
  a minimum recall score.
- `BenchmarkSearch` reports `ns/op`, `B/op`, and `allocs/op` per query.
  Preparation and warmup are outside the timer. `2560x` runs ten passes
  over the 256 queries per sample.
- To save raw logs, create `results/semantic/` and redirect
  stdout, e.g. `> results/semantic/search.txt`. `semantic-prepare`
  uses `-out` for the index directory, not a JSON report.

### Build and storage benchmarks

Measure construction from prepared vectors:

```bash
go test ./internal/semanticbench \
  -run '^$' -bench '^BenchmarkBuild$' -benchmem -benchtime=1x -cpu=1 -timeout=45m -args \
  -dataset="$PWD/data/semantic/wiki-25k" -segments=1 -build-repr=float32

```

**Separate [engine persistence check](../pkg/semantic/index/corpus_bench_test.go).**
Only for an engine checkout: from its root, pass
the absolute path to a prepared `store/` directory. The benchmarks module
does not invoke this package.

```bash
FTS_PERSISTENCE_BENCH_ROOT="/absolute/path/to/artifact/store" \
  go test ./pkg/semantic/index -run '^$' -bench '^BenchmarkPersistenceCorpus$' \
  -benchmem -benchtime=1x -cpu=1 -timeout=45m
```

`Open` and `OpenInt8` report live Go heap after GC (`heap-live-B`).
`B/op` measures cumulative allocations. For peak RSS, run each scenario
in a separate process using a precompiled test binary. Use `/usr/bin/time -v`
on Linux (peak RSS in KiB) or `/usr/bin/time -l` on macOS (bytes).
Mutations use private copies. Use a multi-segment artifact for `Compact`;
it skips when there is nothing to merge or reclaim.

## Common Flags

Available for all `./cmd/bench` dataset modes:

- `-engines=fts-engine,bleve,bluge`
- `-dataset=synthetic|msmarco|wiki-typed`
- `-k=10`
- `-out=./results/run.json`
- `-work=./work`
- `-batch=1000`
- `-warmup=0.10`
- `-concurrency=1`
- `-query-repeats=1`
- `-seed=0xC0FFEE`

What they mean:

- `-engines`: engines to compare
- `-dataset`: corpus mode
- `-k`: top-k used for quality metrics
- `-out`: optional JSON output path
- `-work`: engine work directory
- `-batch`: indexing batch size
- `-warmup`: fraction of queries used only for warmup
- `-concurrency`: parallel search workers
- `-query-repeats`: repetitions of the measured query set; quality is scored once
- `-seed`: deterministic shuffle and sampling seed

## `fts-engine` Flags

These matter only for `fts-engine` runs:

- `-index=slicedradix|hamt|flat`
- `-scorer=none|bm25|tfidf`
- `-lang=none|en|ru|multi|observability`
- `-filter=none|bloom|cuckoo|ribbon`
- `-persist=none|snapshot|segment`
- `-diagnostics`

Default `fts-engine` persistence in this suite is `snapshot`.

Despite its historical name, `-lang` selects the `fts-engine` analysis preset.
The `observability` value uses `textproc.ObservabilityPipeline()` and is intended
for technical identifiers. It affects only `fts-engine`; the Bleve and Bluge
adapters retain their own analyzers.

Examples:

Run `fts-engine` on `hamt`:

```bash
go run ./cmd/bench \
  -engines=fts-engine \
  -dataset=msmarco \
  -msmarco-dir=./data/msmarco \
  -out=./results/local/fts-hamt-msmarco.json \
  -index=hamt
```

Run the flat index with observability analysis:

```bash
go run ./cmd/bench \
  -engines=fts-engine \
  -dataset=synthetic \
  -synth-docs=5000 \
  -synth-queries=500 \
  -index=flat \
  -lang=observability \
  -persist=segment
```

The synthetic corpus is useful as a functional and performance smoke test, but
it is not a representative logs/traces corpus. Keep index, analysis preset, and
dataset independently configurable for controlled comparisons.

Measure persisted `snapshot` output:

```bash
go run ./cmd/bench \
  -engines=fts-engine \
  -dataset=wiki-typed \
  -wiki-dump=./data/wiki/simplewiki-latest-pages-articles.xml.bz2 \
  -out=./results/local/fts-snapshot.json \
  -persist=snapshot
```

Disable persistence for pure in-memory `fts-engine` runs:

```bash
go run ./cmd/bench \
  -engines=fts-engine \
  -dataset=synthetic \
  -synth-docs=100000 \
  -synth-queries=2000 \
  -out=./results/local/fts-inmemory.json \
  -persist=none
```

Enable diagnostics:

```bash
go run ./cmd/bench \
  -engines=fts-engine \
  -dataset=wiki-typed \
  -wiki-dump=./data/wiki/simplewiki-latest-pages-articles.xml.bz2 \
  -out=./results/local/fts-diagnostics.json \
  -diagnostics
```

## Runtime Flow

### `synthetic`

1. Generate synthetic docs and queries.
2. Build each engine index.
3. Force GC and measure retained heap before queries.
4. Run warmup queries.
5. Run measured queries.
6. Print table and optionally write JSON.

### `msmarco`

1. Load `collection.tsv`, queries, and qrels.
2. Apply caps from `-max-docs` and `-max-queries`.
3. Build each engine index.
4. Force GC and measure retained heap before queries.
5. Run warmup queries.
6. Run measured queries.
7. Print table and optionally write JSON.

### `wiki-typed`

1. Load docs from wiki dump or `*.docs.json` cache.
2. Load typed workload from `*.queries.json` + `*.qrels.json`, or regenerate it.
3. Refresh `*.manifest.json`.
4. Build each engine index once.
5. Force GC and measure retained heap before queries.
6. Run each query class separately on the same ready index.
7. Print grouped table and optionally write JSON.

Expected progress logs look like:

```text
bench: loading dataset=wiki-typed
wiki-typed: docs cache hit file=...
wiki-typed: queries cache hit file=...
wiki-typed: qrels cache hit file=...
wiki-typed: manifest ready file=...
bench: preparing engine=fts-engine
bench: engine=fts-engine index ready build_ms=... index_bytes=...
bench: running engine=fts-engine query_class=term docs=... queries=...
```

## Output Semantics

Main table columns:

- `BUILD(s)`: index build duration
- `docs/s`: indexing throughput
- `INDEX(MB)`: on-disk index size reported by the adapter
- `HEAP(MB)`: post-GC retained Go heap delta after index build and commit
- `HEAP_OBJS`: post-GC retained Go heap object-count delta
- `p50/p95/p99`: search latency percentiles
- `QPS`: measured search throughput
- `Recall@k`, `nDCG@k`, `MRR`: quality metrics

Heap values are measured against a post-GC baseline taken immediately before
the engine opens. They describe the ready index before warmup/search and are
retained-memory metrics, not build-time peaks. They exclude mmap, native memory,
RSS, and filesystem cache. Run index variants in separate processes for the
most reliable comparison.

For `wiki-typed`:

- quality metrics come from benchmark-side exact semantics over the corpus
- they are not human relevance labels like MS MARCO qrels

## Practical Defaults

If you do not pass overrides, `./cmd/bench` assumes:

- `-concurrency=1`
- `-warmup=0.10`
- `-batch=1000`
- `-k=10`
- `fts-engine -persist=snapshot`

Recommended starting points:

- smoke check: `synthetic`, `5000 docs`, `500 queries`
- realistic synthetic baseline: `100000 docs`, `2000 queries`
- MS MARCO baseline: `100000 docs`, `2000 queries`
- wiki-typed baseline: `50000 docs`, `200 queries per class`
- [semantic baseline](#semantic-document-search): `25000 docs`, `256 queries`,
  one Float32 segment, `-ef-search=96 -max-results=20`

## Automation

Fetch MS MARCO files:

```bash
./scripts/fetch-msmarco.sh ./data/msmarco
```

Run the built-in suite script:

```bash
MSMARCO_DIR=./data/msmarco ./scripts/run-suite.sh
```

`run-suite.sh` resolves `MSMARCO_DIR` relative to the module directory.

Aggregate JSON shards:

```bash
go run ./cmd/aggregate results/full
```

## Notes From Current Package Review

Nothing obviously dead or broken stands out in the current `benchmarks/` code after the recent refactors.

Two things are still intentionally kept even though they are not core user-facing paths:

- `adapters/mock`: useful for harness bring-up and tests
- `cmd/aggregate` legacy JSON-array fallback: harmless compatibility layer for older shards

If you want, those can be removed later as a separate cleanup pass, but they are not urgent.
