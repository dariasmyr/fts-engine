# llama.cpp embeddings

This optional package implements the engine's
[`embedding.Client`](../../pkg/embedding) for a direct `llama-server` or
[Router Mode](#router-mode). Each client stays bound to one model. Clients
can share an HTTP connection pool; each model needs its own semantic index.
The adapter uses the same Go module and release tag as [Emys](../../readme.md#quickstart).

## Direct server

Connect to an existing server or install `llama-server` (`brew install llama.cpp`
on macOS) and start it with a GGUF embedding model. This BGE-M3 example was
tested with [llama.cpp b13638](https://github.com/ggml-org/llama.cpp/releases/tag/b13638)
on an M5 Pro.

```sh
llama-server -m /path/to/bge-m3.gguf --embedding --alias bge-m3 \
  --host 127.0.0.1 --port 8080 \
  --parallel 24 --ctx-size 98304 --batch-size 4096 --ubatch-size 4096
```

This allocates 4,096 tokens per sequence (98,304 total / 24 slots).
An input must fit the model and physical batch limits, including prefixes
and special tokens. Keep the server running for indexing and search.

```go
// import "github.com/tryemys/emys/v2/integrations/llamacpp"
client, err := llamacpp.New(ctx, llamacpp.Config{
	BaseURL: "http://127.0.0.1:8080", Revision: "example-v1",
	Model: "bge-m3", Dimensions: 1024, ContextTokens: 4096,
})
```

Run the [help-center example](examples/help-center-search/main.go) from the
repository root. It creates a new in-memory index on every run, so it uses
`"example-v1"` as a sample revision. For a persistent index, supply the
[actual deployed revision](#model-identity-and-existing-indexes).

```sh
go run ./integrations/llamacpp/examples/help-center-search
```

## Hugging Face imports

For a single GGUF in the standard Hugging Face snapshot cache, omit `Revision`.
Use the exact ID returned by `GET /v1/models`. For example, with the F16
Nomic model imported into the router:

```go
client, err := llamacpp.New(ctx, llamacpp.Config{
	BaseURL: "http://127.0.0.1:18080",
	Model: "nomic-ai/nomic-embed-text-v1.5-GGUF:F16",
	DocumentPrefix: "search_document: ", QueryPrefix: "search_query: ",
})
```

`New` requests `/props` once after resolving the model. On a router it passes
the selected ID and `autoload=false`. It checks `model_alias` and reads the
repository, commit and relative filename from `model_path`. The resulting
revision is `hf:<owner>/<repo>@<commit>/<relative-file>`. This works offline
and does not require access to the server's filesystem.

This identifies a snapshot, not the file contents. A new repository commit
changes the revision even if the GGUF is unchanged. Editing a cached file in
place is not detected. For local files outside this layout, split GGUFs or a
server that hides `/props`, set `Revision` explicitly.

## Router Mode

Tested with **llama-server build 13368** on macOS. Follow the
[E0 download and SHA-256 checks](docs/router-research.md#reproduce) for BGE-M3
FP16 and Nomic Embed Text v1.5 F16. Save this `models.ini` beside the two files
and start the server from that directory:

```ini
version = 1
[*]
embedding = true
parallel = 1
ctx-size = 2048
batch-size = 2048
ubatch-size = 2048
[bge-m3]
model = ./bge-m3.gguf
[nomic-embed-text]
model = ./nomic-embed-text-v1.5.gguf
```

```sh
llama-server --host 127.0.0.1 --port 18080 --models-preset models.ini --models-max 2
```

To run the help-center example against this router, change its `BaseURL` to
`http://127.0.0.1:18080`. To use both models, create two clients with a shared
`*http.Client` and the revisions supplied by your deployment:

```go
const base = "http://127.0.0.1:18080"
shared := &http.Client{Timeout: 90 * time.Second}
defer shared.CloseIdleConnections()

bge, err := llamacpp.New(ctx, llamacpp.Config{
	BaseURL: base, HTTPClient: shared, Model: "bge-m3",
	Revision: bgeRevision,
	Dimensions: 1024, ContextTokens: 2048,
})
if err != nil {
	return err
}
nomic, err := llamacpp.New(ctx, llamacpp.Config{
	BaseURL: base, HTTPClient: shared, Model: "nomic-embed-text",
	Revision: nomicRevision,
	Dimensions: 768, ContextTokens: 2048,
	DocumentPrefix: "search_document: ", QueryPrefix: "search_query: ",
})
if err != nil {
	return err
}
// Use bge and nomic with separate service.New or service.Open calls.
```

The semantic pipeline adds each prefix once, including the trailing space. Pass unprefixed documents
and queries to the service. Raw `Embed` sends its inputs unchanged.

### Loading and eviction

`--models-max` limits resident models, not the number of presets or clients.
With `1`, alternating clients reload evicted weights. With `2`, both can stay
resident after first use. Neither setting preloads models. Choose `2` for
concurrent use when memory allows. Concurrent cold starts under memory pressure
were not validated. Measure cold loads separately from warm requests.

`New` reads `/v1/models`. With complete live metadata and an explicit
`Revision` it needs only that GET.
For a cold route it sends one float embedding request for `["."]` to the exact
ID, then repeats the GET to verify the route, width and slot. The probe costs
inference and can evict another model. Allow for cold starts in the caller's
context and HTTP timeout, including on later `Embed` calls. `Embed` reuses
the route without discovery, checks the response model and restores row order.

With `--no-models-autoload`, the server operator must
[warm up the route](docs/router-research.md#routing-and-failure-cases) and wait
for `loaded` with `meta`, including after eviction. The adapter never calls
`/models/load` or falls back to another model. If the router cannot report
runtime metadata, use a direct server.

### Model identity and existing indexes

- `Model` is the exact route ID from `/v1/models`. It is required for multiple
  entries. Duplicate IDs are ambiguous. The entire ID, including any suffix,
  is stored as `llama.cpp/<id>`.
- A nonempty `Revision` takes precedence over [snapshot detection](#hugging-face-imports)
  and skips `/props`. The adapter trusts this value. Use a file hash or deployment
  version and account for changes to pooling or tokenization.
- `service.Open` compares the resolved revision to the stored one. Keep using
  the original explicit value for an existing index; switching revision schemes
  can cause a mismatch. Recreate clients when deployments change.
- `Dimensions` and `ContextTokens` check observed values. The slot window comes
  from `meta.n_ctx`, not total allocation or `context_length`. Unknown context
  on a legacy direct server is stored as zero, not a wildcard.
- Reuse an index only with the same ID, revision, dimensions, slot window and
  both prefixes. To reuse the direct **4096**-token index
  above, set `ctx-size`, `batch-size` and `ubatch-size` to `4096` with
  `parallel = 1` for BGE and expect `ContextTokens: 4096`. The **2048**-token
  example intentionally describes a different contract.

## Local integration before release

For demo or benchmark, set `EMYS` and `CONSUMER` to absolute checkout paths.
Run in a subshell to keep the workspace temporary and leave both `go.mod` files intact:

```sh
(
  set -e
  work=$(mktemp -d)
  trap 'rm -f "$work/go.work" "$work/go.work.sum"; rmdir "$work"' EXIT
  cd "$work"
  GOWORK=off go work init "$EMYS" "$CONSUMER"
  export GOWORK="$work/go.work"
  cd "$CONSUMER"
  go list -m -f '{{.Dir}}' github.com/tryemys/emys/v2
  go test ./...
)
```

- [Reproduce the two-model Go tests](docs/router-research.md#e3-repeat-through-the-go-adapter)
- [Index Wikipedia with 25k checkpoints](https://github.com/tryemys/emys-demo#full-wikipedia-shard-with-25k-checkpoints)
- [Compare parallel slot counts](https://github.com/tryemys/emys-benchmark#configuration-sweep)
