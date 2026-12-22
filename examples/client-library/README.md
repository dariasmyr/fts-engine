# Client library examples

Run from the repository root with Go 1.25+. Replace the directory in
`go run` with any linked example's directory. Only the llama.cpp example
needs a model server. For external projects see [module setup](../../readme.md#quickstart).

```sh
go run ./examples/client-library/lexical/keyword-search
go run ./examples/client-library/semantic/search-precomputed-embeddings
go run ./examples/client-library/vector/nearest-neighbors -representation=int8
```

## Lexical search

| Task | Examples |
|---|---|
| Index text | [Keyword search](lexical/keyword-search/main.go), [language preset](lexical/language-preset/main.go), [custom pipeline](lexical/custom-pipeline/main.go), [log events](lexical/search-log-events/main.go) |
| Control matching and ranking | [Field queries](lexical/field-queries/main.go), [field weights](lexical/weight-fields/main.go), [eligible IDs](lexical/filter-by-document-id/main.go) |
| Continue writes after restart | [Save a snapshot](lexical/snapshot/save/main.go) **before** [reopening](lexical/snapshot/reopen/main.go) or [manual restore](lexical/restore-snapshot-data/main.go) |
| Serve a read-only index | [Export a segment](lexical/segment/export/main.go) **before** opening via [files](lexical/segment/open-files/main.go) or [mmap](lexical/segment/open-mmap/main.go) |
| Integrate storage | [Restore with a pipeline](lexical/segment/restore-with-pipeline/main.go), [stream a segment bundle](lexical/stream-segment-bundle/main.go), [intersect a candidate bitmap](lexical/intersect-candidate-bitmap/main.go) |

## Semantic and vector search

- [Publish changes with Commit](semantic/publish-updates/main.go)
- [Reopen, compact and roll back](semantic/reopen-and-rollback/main.go)
- [Use a custom splitter and encoder](semantic/custom-encoding-pipeline/main.go)
- [Search precomputed embeddings](semantic/search-precomputed-embeddings/main.go) or [persist and reopen them](semantic/persist-precomputed-embeddings/main.go)
- [Build an Int8 segment](semantic/int8-segment/main.go)
- [Search nearest vectors with HNSW](vector/nearest-neighbors/main.go)
- [Search help articles](../../integrations/llamacpp/examples/help-center-search/main.go) with a [running llama-server](../../integrations/llamacpp/README.md#run)
