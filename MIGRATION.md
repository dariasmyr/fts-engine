# Migrating to v2

Version 2 requires Go 1.25 or newer. Before upgrading, stop writers, back up
the complete storage directories and keep the original input documents.
Rebuild into separate paths and verify the results before switching readers.

- Change imports from `github.com/dariasmyr/fts-engine/...` to
  `github.com/dariasmyr/fts-engine/v2/...`.
- Replace analyzer descriptors with `fts.PipelineDescriptor`.
- Implement `Fingerprint() string` on custom tokenizers and filters.
- Use package-provided `*fts.Option` values. Custom options and applying options
  after service construction are no longer supported.
- Rebuild v1 snapshots, segment manifests, and bundles. Loaders return
  `fts.ErrPersistenceRebuildRequired`, detectable with `errors.Is`.

Pipeline fingerprints must be self-describing, currently
`sha256:<64 lowercase hexadecimal characters>`, and must change whenever output
behavior changes.

## Go API changes since the earlier v2 baseline

The pre-release `integrations/ollama` module has been removed. Use
the separate `github.com/dariasmyr/fts-engine/integrations/llamacpp` module
and remove the old adapter's `require` and `replace` directives. The
`embedding.Client` interface is unchanged. For a local checkout:

```go
require (
    github.com/dariasmyr/fts-engine/v2 v2.0.0
    github.com/dariasmyr/fts-engine/integrations/llamacpp v0.0.0
)

replace github.com/dariasmyr/fts-engine/v2 => /absolute/path/to/fts-engine
replace github.com/dariasmyr/fts-engine/integrations/llamacpp => /absolute/path/to/fts-engine/integrations/llamacpp
```

Start [llama-server with the desired GGUF](integrations/llamacpp/README.md#run).
Replace `semantic.ollama` in demo YAML with `semantic.llama_url` (default
`http://127.0.0.1:8080`); move any document and query prefixes directly under
`semantic`. For a plain alias, specify `semantic.llama_revision`. In benchmarks
replace `-ollama` with `-llama-url` and, if needed, `-llama-revision`.
`-model` now checks the served alias without its SHA-256 suffix.
Rebuild semantic indexes in a fresh directory: the provider-specific model
identity and revision differ even with the same weights.

The old demo `cmd/fts` is now [build and search](demo/README.md#run).
Replace `go run ./cmd/prepare` with `go run ./cmd/build` in existing scripts;
the experiment runner moved to [semantic-live](benchmarks/README.md#live-indexing-and-search).

The tables compare the public API at `d9b3c848` (F0) with the current source.
The lexical API changes do not require rebuilding v2 snapshots.

| Earlier v2 API | Current API and caller action |
|---|---|
| `pkg/ftspersist` | Import `ftspersist "github.com/dariasmyr/fts-engine/v2/pkg/fts/persistence"` to keep the old local name. |
| `fts.DocID`, `fts.Document`, `fts.Field` / `fts.FieldData`, `fts.DefaultField` | Import `pkg/document` and use `document.ID`, `document.Document`, `document.FieldData`, `document.DefaultField`. This includes IDs in search results, candidate lists, registries and persistence APIs. |
| `service.DocumentEncoder` and `service.QueryEncoder` methods taking `fts.Document` | Accept `document.Document` in `EncodeDocument` and `EncodeQueryDocument`. `document.FieldData.Content()` returns nonempty `Text`, otherwise `Value`. |
| `fts.FieldData.Pipeline` | Configure per-field defaults with `fts.WithFieldPipelines`. For a per-document override, call `engine.IndexWithFieldPipelines(ctx, doc, map[string]fts.Pipeline{"title": p})`. Descriptor checks still apply. |
| `index.SearchLimits.MaxResults`, `index.SearchLimits.MaxCandidateChunks`, `index.Limits.MaxK` | Remove these fields. Set `MaxResults` per request. `EfSearch` controls the beam independently for each query vector and segment, bounded by `MaxEfSearch`. There is no global chunk cutoff or automatic widening. |
| Pre-release semantic stores | Rebuild from source documents or embeddings. SSTA v19 removes three obsolete search limits and rejects earlier versions. |
| `svc.Search`, `SearchWithConfig`, `SearchDocuments`, `SearchDocumentsWithConfig` | Use `svc.Search(ctx, text, opts)` or `svc.SearchDocument(ctx, doc, opts)` with `service.SearchOptions{MaxResults: 20}`. Zero `MaxResults` selects up to ten. Both `service.SearchOptions` and `index.QueryConfig` accept `EfSearch` and `VisitLimit`. Remove `CandidateChunks` from requests: the beam now sets retrieval depth automatically. `result.CandidateChunks` remains a diagnostic. |
| Semantic `hit.DocID`, `hit.Chunks[0].Ref`, `hit.Distance` | Use `hit.BestChunk.DocID`, `hit.BestChunk` and `hit.BestChunkDistance`. Each document has one best match. Remove `MaxChunksPerResult` from requests and index configuration. |
| `RecommendCompaction` / `svc.SelectCompaction` | Only a raw index exposes `idx.SelectCompaction(ctx, policy)` for previews. On a service inspect the actual `result.Selection` after `Compact`. |
| `CompactIfNeeded(ctx, policy)` | `Compact(ctx, index.CompactOptions{Policy: &policy})` selects and applies under the same mutation gate. |
| `err := idx.Compact(ctx, options...)` (also on service) | `result, err := idx.Compact(ctx, opts)` returns `index.CompactionResult` with `Changed` and `Selection`. Pass `index.CompactOptions{}` for full compaction or set `SegmentIDs` to an adjacent range. Policy and explicit IDs are mutually exclusive. |
| `CompactionPolicy.MergeAtSegments`, `.ReclaimAtStaleRows` | `MergeSegmentThreshold`, `StaleRowThreshold`. `MaxRebuildRows` still caps the live rows selected by policy. |
| `service.New(client, cfg)` | `service.New(ctx, client, cfg)` creates a RAM service by default. Set `cfg.Persistence = &service.PersistenceConfig{Path: root}` for a new durable service. |
| `service.NewService` | `service.NewWithEncoders(idx, documentEncoder, queryEncoder)` accepts an in-memory index only. Use a raw store for durable custom embeddings. |
| `Load` / `service.Restore` | `service.Open(ctx, client, service.OpenOptions{Path: root})` restores a saved pipeline and checks the model. For raw access use `index.Open(ctx, root, index.OpenOptions{})` and `store.Index()`. |
| `Save`, `SaveService`, `CommitAndSave`, `CompactAndSave` and service variants | Bind storage at creation. Use `Commit(ctx)` and `Compact(ctx, opts)` for both RAM and durable writes. There is no standalone export of a RAM index. |
| `pkg/semantic/persistence` | Import `pkg/semantic/index` for `Store`, `Create`, `Open`, `Inspect`, `Prune`, `RestoreGeneration`, storage options and errors. The saved pipeline contract and limits are `index.PipelineContract` and `index.EncodingLimits`. |
| `*index.Index`, `*index.Store` | Use `index.Index` and `index.Store` values, including for `service.NewWithEncoders`. Copies share state. Check constructor errors before use; compare optional handles with `(index.Index{})` or `(index.Store{})` instead of `nil`. |
| `BeforePublish`, `index.WithPersistence`, `index.Persistence` | `index.New(cfg)` creates an in-memory index. For durable writes use `index.Create` or `index.Open`, then `store.Index()`. Custom storage callbacks are no longer public. |
| `ExpectedCurrentGeneration`, `ReuseCache`, `Int8Workspace` | Remove caller-managed state. Store checks the generation and manifest hash and owns segment reuse. Choose `vector.Int8` in the index config or open options for RAM only. |
| `idx.Snapshot`, `index.Restore`, `svc.Index`, `svc.Config`, `svc.Snapshot` | Use `Statistics()` and `DocumentIDs(ctx)` for committed data, `index.Inspect` for stored metadata and `index.Open` to reopen an index. Physical snapshots are internal. |
| `idx.View() == old` | Keep the returned view for consistent reads. Each call returns an independent handle, so pointer equality no longer identifies a publication. |
| `ReadCurrentMetadata`, `SetCurrentGeneration` | Use `index.Inspect` and `index.RestoreGeneration`. Stop writers and discard handles before rollback; open again afterwards. |

**Vector search.** Use `vector.NewSpec(dimensions)` and
`vector.NewFloat32MatrixFromVectors(spec, count, rows)` for prepared rows. Remove distance
metric and normalization settings from callers, including semantic index
configuration. Both rows and queries must have nonzero norm; the index
normalizes them and uses cosine distance. Existing cosine data retains its
distance semantics. Squared-L2 indexes cannot be opened as cosine indexes.

**Vector store sentinels.** Update `errors.Is` checks to use `pkg/vector`:

| Earlier name | Current name |
|---|---|
| `ErrMatrixBuilderFinalized` / `ErrSealed` | Removed: matrix construction no longer has a separate finalization step. |
| `ErrCorruptMatrixFile` | `ErrCorruptFile` |
| `ErrUnsupportedMatrixFileVersion` | `ErrUnsupportedVersion` |
| `ErrMatrixFileLimitExceeded` | `ErrLimitExceeded` |

SVEC v3 bytes are unchanged. Use `errors.Is` with the owning package's
sentinels, for example `index.ErrUnsupportedVersion` for an incompatible
semantic store. Diagnostic prefixes are not part of the API.

## Semantic storage migration

The supported records are `CURRENT` (SCUR v1), manifest (SMAN v7),
index metadata (SSTA v19), vectors (SVEC v3) and graph (VHNG v2).
Even with SMAN v7, SSTA v18 is incompatible. There is no automatic conversion.
Rebuild from the original documents or matching embeddings in a fresh path.
Verify committed document IDs and representative searches after reopening.
Keep the old root and matching binary together for rollback; restoring a
generation does not convert formats.
Creation installs empty generation 1 and refuses an existing `CURRENT`.
Raw stores do not infer a model from vectors. Passing `CreateOptions.Pipeline`
asserts a matching `index.PipelineContract` for all writes. An unbound raw
root cannot be opened through `service.Open`.

SVEC v3 stores prepared Float32 rows even for Int8 search. Reopening switches
the in-memory representation without rebuilding existing graph topology.
Allow for the largest rebuilt file and the generation load budget in `Limits`.
See [semantic persistence](readme.md#semantic-persistence) for platform support.

Changed commits and compactions are durable on success. A pre-replacement
failure preserves pending work. Retry only on a ready store. On
`ErrIndeterminate` the candidate is already visible in RAM and pending changes
are cleared. For this error or `ErrStaleGeneration`, reopen and reconcile
committed data before writing again. `Inspect` cannot resolve durability.
`Prune` is separate and counts `CURRENT` plus its ancestors toward retention.

**No-ops.** A non-nil empty `SegmentIDs` slice selects no segments; nil IDs
without a policy select all. Unchanged compactions and empty commits skip
storage and do not verify `CURRENT`.
Commit enforces its segment and stale limits with at most two partial passes,
then a full fallback if needed. Soft policy rebuild caps do not limit Commit.
