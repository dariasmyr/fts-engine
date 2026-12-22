# Advanced demo configuration

Start with the [six-city example](../README.md). For Wikipedia, copy
[`config_advanced.yaml`](config_advanced.yaml) to `config_local.yaml` and
adjust the paths. All paths are relative to the **working directory** (`demo/`).
Configuration precedence: `-config`, `CONFIG_PATH`, `./config/config_local.yaml`,
then built-in defaults. Explicit missing files and unknown YAML keys are errors.

`data_dir` sets the paths for `documents.jsonl`, `fts/` and `semantic/` together.
Use either `data_dir` **or** the separate paths in the advanced file.

## Preparing and migrating data

- Keep `documents_path` (default `./data/documents.jsonl`) outside both
  index directories. It stores ID, title, URL and abstract. The adjacent
  `.state.json` binds the ordered corpus, lexical file metadata, build settings
  and semantic generation. The engine verifies the model when opening the
  store. New sets check lexical names, sizes and modification times, not
  every byte. Preserve timestamps when copying. Older sets retain their full
  checksum check. Keep these files together. Each file is
  published separately; only a ready state with matching data is searchable.
- Start with fresh, distinct paths. Enable persistence and `save_on_build`
  for new indexes. The command determines whether to build or load:
  `prepare` resumes matching checkpoints and `search` only loads, regardless
  of legacy `load_on_start` flags. A missing explicit config is an error.
- To resume an interrupted embedding run or restore a missing display file,
  rerun `prepare` with the original configuration and dump. For a changed
  corpus, model, prefixes or build settings, use new paths for all outputs.
  Search beam width and in-memory quantization may change at open time.
- Migrating from `cmd/fts` without preparation metadata: use the **same**
  dump, document limit and model settings, a new `documents_path` and a new
  `fts.persistence.path`. Keep the old `semantic.persistence.path` to reuse
  a complete model-backed store. Disable compaction and set semantic
  `save_on_build: false` for a read-only import. `prepare` checks the model,
  build parameters and complete document ID set before adoption. An old
  partial store without a corpus fingerprint requires a new semantic path.
  Old lexical snapshots alone cannot prove which dump they belong to.

## Lexical search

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
the semantic HNSW index. It uses Ollama with `bge-m3:latest` by default.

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
ollama pull bge-m3
ollama serve
```

Example for a separate semantic store:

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
    model: "bge-m3:latest"
  persistence:
    enabled: true
    path: "./data/wiki-bge/semantic"
    save_on_build: true
    max_file_bytes: 1073741824 # 1 GiB
    max_load_bytes: 8589934592 # 8 GiB
```

Ollama defaults to `http://localhost:11434`. The client discovers dimensions
and context at startup. Set `base_url` for another server or `dimensions` to
require an exact positive size. Only `nomic-embed-text` and its `:latest` tag
default to `search_document: ` and `search_query: `. Set `document_prefix`
or `query_prefix` to `""` to disable either default.

BGE-M3 uses no prefixes. Use fresh output paths when changing models.

`ef_search` sets the beam width per query vector and segment. The engine
selects the best chunk per document across all searches before limiting the
document count. It does not widen the beam to fill the result list. Remove
`candidate_chunks` from old configs: it is now only a diagnostic counting
unique chunks across all searches.

### Choosing how to start

Both commands require durable storage for enabled indexes. During preparation
`semantic.persistence.save_on_build: false` requires an existing complete
store and `compaction.enabled: false`. Search never builds or prunes.
Search-only is a demo policy: opening still requires filesystem locking and sync.
An invalid `CURRENT`, corrupt files or an incompatible model stop an attempted
open. Use a fresh path to rebuild older manifests (only SMAN v7 is supported).
`quantize: true` selects Int8 search in RAM, including on reopen. It does not
rebuild existing graphs or change the prepared Float32 rows stored on disk.

For higher recall, set `semantic.search.ef_search: 200` in your existing
configuration, or run `(cd demo && go run ./cmd/search -config ./config/config_high_recall.yaml)`
for the bundled cities example.
Search settings apply on the next launch, including to a loaded graph.
`semantic.build` applies only when creating a new index: loading `CURRENT`
retains its persisted build settings. To use the new construction settings
with an older corpus, build it in a fresh semantic persistence path.

In the CUI, `Ctrl+T` cycles through `syntax`, `plain`, and `semantic` modes.
Semantic mode uses natural-language queries and displays cosine distance; lower
distance is better. The demo joins the title, abstract and extract before
splitting the text. Each chunk produces one vector.

New indexes use byte windows chosen for the English Wikipedia example:
2,500 UTF-8 bytes per chunk as a target, a hard maximum of 3,000 bytes
and 400 bytes of overlap. The splitter prefers paragraph boundaries.
These sizes exclude the model prefix and do not guarantee a token count.
Reopening or resuming an existing index keeps its saved chunk sizes.
To choose a different profile for a new index, specify `semantic.chunking`
with `target_bytes`, `max_bytes` and `overlap_bytes`. These settings are
independent of the model's token window. `prepare` rejects an explicit
profile that conflicts with a checkpoint; `search` uses the stored profile.

The demo's model-backed service uses `encoding.Pipeline` for document and
query preparation. Keep the Ollama tag on the same revision while the demo runs.
The client reads the context window from Ollama and checks the digest only at startup. After changing the revision,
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
in the demo because one compacted 244k × 1024 `vectors.bin` file is about 953 MiB;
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
```

Run `prepare`. It loads or builds the index at
`semantic.persistence.path`, adds missing documents, compacts the resulting
segments, and saves the compacted generation. When `prune` is enabled, it first
reloads that generation and verifies its statistics, then prunes old generations
and unreachable segment objects before marking the corpus ready:

```bash
(cd demo && go run ./cmd/prepare -config ./config/config_local.yaml)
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
For experiments, replace `mode.type: experiment` with
[`semantic-live -mode=both`](../../benchmarks/README.md#live-indexing-and-search)
or `-mode=lexical`. Replace `semantic.compaction.profile_path` with the
runner's `-profiles` flag. Remove both retired settings from the demo YAML.
