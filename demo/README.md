# Lexical and semantic search in a terminal

Search [six short city descriptions](testdata/cities.xml) using keywords,
query syntax or natural language. Both indexes use the same document IDs.

## Run

For Wikipedia, skip to [full-shard indexing](#full-wikipedia-shard-with-25k-checkpoints).

Install Go 1.25+ and `llama-server` (`brew install go llama.cpp` on macOS).
From `demo/`, download BGE-M3 FP16 once and start the server:

```sh
./scripts/download-model.sh
./scripts/serve.sh
```

The [download script](scripts/download-model.sh) uses `curl` to fetch the
[GGUF](https://huggingface.co/gpustack/bge-m3-GGUF) (~1.1 GiB), verifies its
SHA-256 and saves it to `demo/models/bge-m3.gguf` (ignored by Git).

**Already have the model?** Skip the download and pass its location directly:

```sh
./scripts/serve.sh "$HOME/Models/bge-m3.gguf"
```

The [server script](scripts/serve.sh) accepts absolute paths or paths relative
to your working directory. An argument overrides `GGUF`, which overrides the
default file. The file hash identifies the model revision, so moving the same
file preserves index compatibility. Set `LLAMA_SERVER` to override the binary on PATH.
For [manual setup](../integrations/llamacpp/README.md#run) or an existing
server, skip the script. Stop it with **Ctrl+C** after searching.

In another terminal, also from `demo/`:

```bash
go run ./cmd/build -config ./config/config_local_example.yaml
go run ./cmd/search -config ./config/config_local_example.yaml
```

`build` creates both indexes once. Run `search` again any time without
the XML. **Without a model server**, set `semantic.enabled: false` in the
[example YAML](config/config_local_example.yaml) and run the two Go commands.
This also lets you search an existing combined corpus offline.

## Try it

Press **Ctrl+T** to switch modes and **Enter** to search.

| Mode | Query | What to look for |
|---|---|---|
| Syntax | `canals AND gondolas` | Venice matches both words. |
| Plain | `gondolas` | Find a term in the abstract. |
| Semantic | `Where can I swim in hot springs in winter?` | Reykjavik mentions geothermal pools. Ranking depends on the model. |

Use **Tab** to focus the result limit or the results, **↑/↓** to scroll,
and **Ctrl+C** to exit. Semantic results show cosine distance (lower is closer).

## Full Wikipedia shard with 25k checkpoints

Put `enwiki-latest-abstract1.xml.gz` under `demo/data/`. Run the following
commands from `demo/` in two terminals.

**Terminal 1 — serve BGE-M3.** [Download or select the model and start the server](#run)
and leave it running for indexing and search. If it is already running, skip
this step. Starting the server alone does not index documents.

**Terminal 2 — build both indexes.** On macOS, run:

```sh
caffeinate -i go run ./cmd/build -config ./config/config_llamacpp.yaml
```

`caffeinate -i` prevents idle system sleep while `build` runs. It is
optional and does not change indexing settings. On Linux or without sleep
prevention, run this **instead**:

```sh
go run ./cmd/build -config ./config/config_llamacpp.yaml
```

The [batched profile](config/config_llamacpp.yaml) saves the corpus and
indexes under `./data/wiki-bge-llama-example/`. After `Corpus ready`, start
search in terminal 2:

```sh
go run ./cmd/search -config ./config/config_llamacpp.yaml
```

`max_documents: 0` reads the whole shard. **Do not set it to 25000** unless
you want to stop after the first 25,000 documents. The lexical index builds
separately. Semantic indexing uses these settings:

| `semantic` key | Example | Meaning |
|---|---:|---|
| `workers` | 2 | Concurrent document groups |
| `document_batch` | 32 | Documents per worker group; defaults to `embed_batch` |
| `embed_batch` | 32 | Texts per HTTP request; one document can produce several chunks |
| `checkpoint_documents` | 25000 | Documents per durable commit, plus a final partial group |

Each `Semantic index saved` log shows the total documents, live vectors,
segments and generation after a successful commit. If interrupted,
rerun `build` with the original dump and config. It skips committed document
IDs. For 244,014 eligible documents expect ten commits before compaction.

## Configuration

Paths are relative to `demo/`. Configuration precedence: `-config`, `CONFIG_PATH`,
`./config/config_local.yaml`, built-in defaults. Explicit missing files and
unknown keys are errors. Copy [config_advanced.yaml](config/config_advanced.yaml)
to `config_local.yaml` for individual storage paths instead of `data_dir`.

```yaml
dump_path: ./testdata/cities.xml
data_dir: ./data/cities-bge
fts:
  index: slicedradix
semantic:
  enabled: true
  llama_url: http://127.0.0.1:8080
  model: bge-m3
  dimensions: 1024
  context_tokens: 4096
```

- BGE-M3 uses no prefixes. The adapter checks the model name, dimensions and per-sequence context against the running server.
  When switching models, choose a fresh `data_dir` and run `build` again.
- For other models, configure `semantic.document_prefix` and `semantic.query_prefix`
  if needed. The default splitter uses the model context as a byte-window heuristic.
  Override `semantic.chunking` with `target_bytes`, `max_bytes` and `overlap_bytes`.
  Bytes exclude prefixes and do not guarantee a token count. Reopening retains
  the stored splitter; `build` rejects conflicting explicit settings.
- Use `fts.pipeline.preset: custom` for Wikipedia or `observability` for technical
  identifiers. Custom filter settings apply only to `custom`. See the
  [index comparison](../readme.md#choosing-an-index).
- `semantic.build` controls graph construction. You can change `search.ef_search`
  and `persistence.quantize` at open time. Try [high recall](config/config_high_recall.yaml)
  on the prepared cities corpus. Int8 changes in-memory scoring, not disk vectors.

### Storage and migration

Keep `documents.jsonl`, its `.state.json`, `fts/` and `semantic/` together.
Preserve file timestamps when copying: preparation metadata binds the corpus,
lexical file metadata, settings and semantic generation. With separate paths,
keep the display file outside both indexes. Enable persistence and `save_on_build`
for new builds. `build` and `search` determine whether to build or load,
regardless of `load_on_start`.

Coming from `cmd/fts` on `master`? Run `build` with a fresh `data_dir`.
The old lexical index alone lacks the display data and state file that
`search` uses to verify the corpus.

### Semantic compaction

`build` optionally compacts after the last commit. `mode: policy` runs at
most one pass. `merge_segment_threshold` counts segments, `stale_row_threshold`
counts obsolete rows in one segment and `max_rebuild_rows` caps live rows
rebuilt. Zero disables the corresponding threshold or cap. `mode: full`
accepts no thresholds and merges all segments unless already clean and singular.

Checkpoint pruning keeps at least two generations when available. Final
`prune: true` reloads and verifies `CURRENT` even after a skipped pass, then
keeps `retain_generations` including `CURRENT`. A prune error does not undo
a commit. Size limits and recovery are covered in [semantic persistence](../readme.md#semantic-persistence).

## Troubleshooting

- Missing display file? Rerun `build` with the original XML and config.
  `search` requires a ready corpus; it never finishes a partial build.
- Connection or model error? Check the server URL and `/v1/models`. For a
  plain alias, supply `semantic.llama_revision` in the config.
  For a combined corpus, disable semantic search to query it offline.
- Changed the model revision, corpus or build settings? Use a new `data_dir`
  and run `build`. Keep the old directory for the original configuration.

## Code guide

1. [Build](internal/client/build.go) loads documents and builds the
   [lexical fields](internal/client/indexing.go) and [semantic vectors](internal/client/semantic.go).
2. [Search](internal/client/search.go) opens the saved indexes and loads
   titles, URLs and abstracts from `documents.jsonl`.
3. [The client adapter](internal/client/app_ui.go) translates library results
   for the [Bubble Tea CUI](internal/adapters/cui/).
