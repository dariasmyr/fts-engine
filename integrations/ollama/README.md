# Ollama embedding client

This optional Go 1.25+ module implements the engine's `embedding.Client`.
Import `github.com/dariasmyr/fts-engine/integrations/ollama`. Before the
first release, see [local module setup](../../MIGRATION.md#go-api-changes-since-the-earlier-v2-baseline).

```go
client, err := ollama.New(ctx, ollama.Config{Model: "bge-m3:latest"})
if err != nil {
	return err
}
```

Pass `client` to `service.New` or `service.Open`. See the
[help-center example](examples/help-center-search/main.go). With Ollama
running, from `integrations/ollama/`:

```bash
ollama pull bge-m3
OLLAMA_MODEL=bge-m3:latest go run ./examples/help-center-search
OLLAMA_MODEL=bge-m3:latest go test -tags=integration -run '^TestIntegrationEmbed$' -count=1 -v .
```

`OLLAMA_URL` overrides the server in these commands. Regular `go test ./...`
uses local fixtures and HTTP test servers.

## Configuration and model identity

- Only `Model` is required. `BaseURL` defaults to `http://localhost:11434`.
  Supply `HTTPClient` for your own transport and timeouts (default: 60 s).
  `MaxResponseBytes` defaults to 32 MiB per response.
- `New` checks the digest via `/api/tags` before and after `/api/show`.
  It reads the architecture's embedding length and context length in tokens
  and checks embedding capability when advertised. Set `Dimensions` to a
  positive expected size to reject a mismatch; zero means discovery.
- `/api/embed` uses a tag, not a pinned digest. Keep it stable for the
  client's lifetime. After a revision change, construct a new client and
  rebuild in a new directory, even if dimensions match.
- `DocumentPrefix` and `QueryPrefix` default to empty. The engine's text
  pipeline applies them; raw `Embed` accepts already prepared text. For
  Nomic the example sets `search_document: ` and `search_query: ` explicitly.
- Keep `Truncate` false to catch inputs exceeding the model context. Chunk
  sizes are UTF-8 bytes, not token counts. With truncation enabled a vector
  may represent only part of the stored range.
