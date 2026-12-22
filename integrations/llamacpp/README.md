# llama.cpp embeddings

This [optional Go module](go.mod) implements the engine's
[`embedding.Client`](../../pkg/embedding) for a single-model `llama-server`.
The repository workspace includes it. For a local checkout, external projects
need [the engine replacement](../../readme.md#quickstart) and
`replace github.com/dariasmyr/fts-engine/integrations/llamacpp => /absolute/path/to/fts-engine/integrations/llamacpp`
in their `go.mod`.

## Run

Connect to an existing server or install `llama-server` (`brew install llama.cpp`
on macOS) and start it with a GGUF embedding model. This BGE-M3 example was
tested with [llama.cpp b13638](https://github.com/ggml-org/llama.cpp/releases/tag/b13638)
on an M5 Pro.

```sh
export GGUF=/path/to/bge-m3.gguf
DIGEST=$(shasum -a 256 < "$GGUF" | cut -d ' ' -f 1)
llama-server -m "$GGUF" --embedding --alias "bge-m3-$DIGEST" \
  --host 127.0.0.1 --port 8080 \
  --parallel 24 --ctx-size 98304 --batch-size 4096 --ubatch-size 4096
```

This allocates 4,096 tokens per sequence (98,304 total / 24 slots).
An input must fit the model and physical batch limits, including prefixes
and special tokens. Keep the server running for indexing and search.

## Connect

```go
// import "github.com/dariasmyr/fts-engine/integrations/llamacpp"
client, err := llamacpp.New(ctx, llamacpp.Config{
	BaseURL: "http://127.0.0.1:8080",
	Model: "bge-m3", Dimensions: 1024, ContextTokens: 4096,
})
```

`New` reads `/v1/models`. `Model` (without the digest), `Dimensions` and
`ContextTokens` optionally check the alias, `meta.n_embd` and `meta.n_ctx`.
For a plain alias, set `Revision` explicitly. The adapter trusts the declared
identity: change the revision when weights, pooling or tokenization change.
Set `DocumentPrefix` and `QueryPrefix` only if required by the model.

Pass `client` to `service.New` or `service.Open`. The adapter checks the
response model and restores input order from `/v1/embeddings` row indices.

- [Run the help-center example](examples/help-center-search/main.go): `go run ./integrations/llamacpp/examples/help-center-search` from the root. Override the endpoint with `LLAMA_URL` and a plain alias's revision with `LLAMA_REVISION`.
- [Index Wikipedia with 25k checkpoints](../../demo/README.md#full-wikipedia-shard-with-25k-checkpoints)
- [Compare parallel slot counts](../../benchmarks/README.md#configuration-sweep)
