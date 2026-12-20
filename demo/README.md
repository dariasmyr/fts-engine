# demo

Interactive terminal demo app for `fts-engine`.

This module is intended to run inside the repository root workspace defined by `../go.work`. Its `go.mod` also keeps a local `replace ../` fallback so module-local commands keep resolving the root library module.

## Run

From repository root:

```bash
(cd demo && go run ./cmd/fts)
```

With an explicit config file:

```bash
(cd demo && go run ./cmd/fts -config ./config/config_local.yaml)
```

## Config

- default config path: `./config/config_local.yaml`
- example config: `./config/config_local_example.yaml`

The app depends on the public library module at `github.com/dariasmyr/fts-engine/v2/pkg/...` and keeps its app-specific code inside `demo/internal/*`.

Relevant FTS choices:

- `fts.index`: `slicedradix`, `hamt`, or `flat`
- `fts.pipeline.preset`: `custom` or `observability`
- custom pipeline filter settings apply only when `preset: custom`

For an observability-oriented run, select:

```yaml
fts:
  index: "flat"
  pipeline:
    preset: "observability"
```

Keep the default `custom` preset for the bundled Wikipedia corpus. When changing
the index or pipeline, use a fresh persistence path or rebuild persisted data.
Segments and mutable snapshots validate one pipeline identity per indexed field.

The demo uses `demo-custom` as a diagnostic name and derives compatibility from
the tokenizer and selected filter configuration. Rebuild persistence created with
legacy name/version-only fingerprints; those fingerprints cannot prove
historical pipeline compatibility and are rejected.

## Semantic search

The demo can optionally index the complete corpus selected by `dump_path` into
the semantic HNSW index. It uses Ollama with `nomic-embed-text` by default.

For a smaller build, set the root-level document limit. The loader stops reading
the compressed XML after reaching the limit, and both lexical and semantic
indexes receive the same corpus:

```yaml
dump_path: "./data/enwiki-latest-abstract1.xml.gz"
max_documents: 25000 # 0 indexes the complete dump
```

Use separate lexical and semantic persistence paths for limited builds. Loading
or overwriting a full-corpus generation with a limited corpus would produce a
measurement against the wrong persisted state.

```bash
ollama pull nomic-embed-text
ollama serve
```

Enable the `semantic` section from `config/config_local_example.yaml`:

```yaml
semantic:
  enabled: true
  workers: 2
  checkpoint_documents: 25000
  max_live_vectors: 1000000
  build:
    max_neighbors: 16
    ef_construction: 128
  search:
    ef_search: 96
  ollama:
    base_url: "http://localhost:11434"
    model: "nomic-embed-text:latest"
    dimensions: 768
    context_tokens: 2048
    document_prefix: "search_document: "
    query_prefix: "search_query: "
  persistence:
    enabled: true
    path: "./data/semantic/local"
    load_on_start: true
    save_on_build: true
    max_file_bytes: 1073741824 # 1 GiB
    max_load_bytes: 8589934592 # 8 GiB
```

`ef_search` sets the beam width per query vector and segment. The engine
selects the best chunk per document across all searches before limiting the
document count. It does not widen the beam to fill the result list. Remove
`candidate_chunks` from old configs: it is now only a diagnostic counting
unique chunks across all searches.

### Choosing how to start

With `semantic.persistence.enabled: false`, the demo builds in RAM and ignores
the storage path. With persistence enabled:

| `load_on_start` | `save_on_build` | Behavior |
|---|---|---|
| true | true | Open `CURRENT` and resume, or create a new store if absent. |
| false | true | Create a new store; an existing `CURRENT` is an error. |
| true | false | Open for search only if `CURRENT` exists. Missing corpus IDs fail before embedding. Otherwise build in RAM. |
| false | false | Build in RAM without checking the path. |

`save_on_build: false` logs a warning and requires `compaction.enabled: false`.
Search-only is a demo policy: opening still requires filesystem locking and sync.
An invalid `CURRENT`, corrupt files or an incompatible model stop an attempted
open. Use a fresh path to rebuild older manifests (only SMAN v7 is supported).
`quantize: true` selects Int8 search in RAM, including on reopen. It does not
rebuild existing graphs or change the prepared Float32 rows stored on disk.

For higher recall, set `semantic.search.ef_search: 200` in your existing
configuration, or run `(cd demo && go run ./cmd/fts -config ./config/config_high_recall.yaml)`
with the demo's default paths.
Search settings apply on the next launch, including to a loaded graph.
`semantic.build` applies only when creating a new index: loading `CURRENT`
retains its persisted build settings. To use the new construction settings
with an older corpus, build it in a fresh semantic persistence path.

In the CUI, `Ctrl+T` cycles through `syntax`, `plain`, and `semantic` modes.
Semantic mode uses natural-language queries and displays cosine distance; lower
distance is better. Each wiki document is embedded as one combined
title/abstract/extract input, which keeps the current 244,014-document shard at
roughly one vector per document instead of one vector per source field.

The demo's model-backed service uses `encoding.Pipeline` for document and
query preparation. Keep the Ollama tag on the same revision while the demo runs.
The client checks the digest only at startup. After changing the revision,
dimensions, prefixes, or chunking, restart and rebuild in a fresh persistence path.
Leave `semantic.ollama.truncate: false` so oversized chunks fail instead of
silently losing text.

During a durable build, the demo commits a resumable checkpoint every
`semantic.checkpoint_documents` source documents. On restart it reads committed
document IDs from the saved generation and embeds only missing corpus documents.
With the default 25,000-document interval, an interruption loses at most the
currently uncommitted interval rather than the complete embedding run.
`semantic.persistence.max_load_bytes` is a validation budget, not a reserved
allocation. The persistence reader applies conservative multipliers to vector,
graph, and state files; the demo uses 8 GiB so the approximately 244k-vector
Wikipedia generation passes validation. Old generations and unreachable
segment objects are pruned after a successful checkpoint, retaining at least two
generations when available. A prune warning does not undo a checkpoint.

`semantic.persistence.max_file_bytes` bounds each persistence file. It is 1 GiB
in the demo because one compacted 244k × 768 `vectors.bin` file is about 715 MiB;
the library's lower default is sufficient only while those vectors remain split
across multiple segments.

### Semantic compaction

Compaction is an optional final step of normal semantic indexing. It runs in
place after missing documents are indexed and committed:

```yaml
semantic:
  compaction:
    enabled: true
    mode: policy
    merge_segment_threshold: 12
    stale_row_threshold: 5000
    max_rebuild_rows: 50000
    retain_generations: 2
    prune: true
    # profile_path: "./data/profiles/semantic-compaction"  # optional diagnostics
```

Run the demo normally. It loads or builds the index at
`semantic.persistence.path`, adds missing documents, compacts the resulting
segments, and saves the compacted generation. When `prune` is enabled, it first
reloads that generation and verifies its statistics, then prunes old generations
and unreachable segment objects before starting the CUI:

```bash
(cd demo && go run ./cmd/fts -config ./config/config_local.yaml)
```

`policy` performs at most one maintenance pass per run. Merge counts committed
segments (0 disables; otherwise at least 2); stale counts obsolete rows **in one
segment** (0 disables). The cap counts live rows to rebuild (0 means no cap).
These are illustrative values for roughly 25k-row segments. With the example's
hard limits (16 segments, one million stale vectors), a clean 10-segment index
skips. A skip creates no generation and does not confirm CURRENT. `mode: full`
(also the legacy default) accepts no policy thresholds and rebuilds all segments
unless already clean and at most one segment remains.

`retain_generations` includes CURRENT and follows parent links. Final pruning defaults to one; ingestion
checkpoints keep at least two, or the configured count if larger. With final
`prune: true`, even a skipped pass reloads and verifies CURRENT before pruning.
Without final pruning the extra verification load is omitted. After an uncertain
write the demo stops the operation and attempts to reload CURRENT with the same
embedding client. Even a successful reopen reports the uncertainty and stops
the run; no batch is replayed automatically. Restart after a stale write.
Final verification or prune errors stop startup without undoing compaction.

The demo logs the actual selection and row counts returned by `Compact`.
`durable_compact_and_save_duration` includes selection, HNSW work and save.
Compare it with historical **compact + save**; verify and prune have their own
timers. Only setting `profile_path` enables forced GC, heap and allocation
measurements, and directory-size scans for compaction. Directory sizes are
retained bytes, not write traffic. `cpu.pprof` covers
the durable call. `heap.pprof` is captured after a GC, while `allocs.pprof`
contains cumulative process allocation samples. Inspect them with, for example,
`go tool pprof ./data/profiles/semantic-compaction/cpu.pprof`.

## Measure full-dump indexing

Set `mode.type: experiment`, enable semantic search, and use a fresh semantic
persistence path (or remove the old path) before running:

```bash
(cd demo && go run ./cmd/fts -config ./config/config_local.yaml)
```

The structured log reports separate measurements for:

- embedding (`documents_per_second`);
- memory-only commit (`hnsw_duration`) or durable checkpoint (`durable_commit_and_save_duration`, including HNSW construction and publication);
- pruning duration and on-disk bytes;
- each resumable semantic checkpoint and generation;
- total duration, current heap, and total allocated bytes.

The measurement covers every document in the single file named by `dump_path`.
The bundled `enwiki-latest-abstract1.xml.gz` currently contains 244,014
documents; it is one abstract-dump shard, not all English Wikipedia shards.
At 768 dimensions, one vector per bundled document has a raw float32 payload of
about 715 MiB; the HNSW graph, references, persistence metadata, and transient
build copies require additional disk and memory.
Run on an otherwise idle machine and keep the model, worker count, dump, and
Ollama settings unchanged when comparing results.

On Apple Silicon, start with two workers. Four workers favor maximum throughput
and can keep both CPU preprocessing and Metal inference continuously saturated,
which noticeably increases package temperature. Use one worker for the coolest
run, or four only when sustained maximum load is acceptable.
