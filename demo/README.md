# Lexical and semantic search in a terminal

Search [six short city descriptions](testdata/cities.xml) using keywords,
query syntax or natural language. Both indexes use the same document IDs.

## Run

From `demo/`, with Go 1.25+ and a running Ollama server:

```bash
ollama pull bge-m3
go run ./cmd/prepare -config ./config/config_local_example.yaml
go run ./cmd/search -config ./config/config_local_example.yaml
```

`prepare` builds both indexes once. Run `search` again any time without
the XML. **Without Ollama**, set `semantic.enabled: false` in the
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

## Change the example

```yaml
dump_path: ./testdata/cities.xml
data_dir: ./data/cities-bge
fts:
  index: slicedradix
semantic:
  enabled: true
  ollama:
    model: bge-m3:latest
```

- BGE-M3 uses no prefixes. The adapter discovers dimensions and context.
  When switching models, choose a fresh `data_dir` and run `prepare` again.
- For your own data, follow the linked XML example or use a Wikipedia Abstracts
  `.xml.gz` file. Set `dump_path`, choose a fresh `data_dir` and run `prepare`.
  To resume an interrupted build, keep the same paths and settings.
- [Advanced configuration](config/README.md) covers ranking, chunking,
  checkpoints, migration and compaction.

## Troubleshooting

- Interrupted `prepare`? Rerun it with the original XML and config. `search`
  requires a ready corpus; it never finishes a partial build.
- Ollama connection or model error? Check `ollama list` and the server URL.
  For a combined corpus, disable semantic search to query it offline.
- Changed the model revision, corpus or build settings? Use a new `data_dir`
  and run `prepare`. Keep the old directory for the original configuration.

## Code guide

1. [Prepare](internal/client/prepare.go) loads documents and builds the
   [lexical fields](internal/client/indexing.go) and [semantic vectors](internal/client/semantic.go).
2. [Search](internal/client/search.go) opens the saved indexes and loads
   titles, URLs and abstracts from `documents.jsonl`.
3. [The client adapter](internal/client/app_ui.go) translates library results
   for the [Bubble Tea CUI](internal/adapters/cui/).
