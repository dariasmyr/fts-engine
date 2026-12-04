# Migrating to v2

Version 2 introduces a deliberate breaking change to pipeline identity and
persistence metadata.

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

The tables compare the public API at `d9b3c848` (F0) with the current source.
These changes do not require rebuilding v2 snapshots or semantic generations.

| Earlier v2 API | Current API and caller action |
|---|---|
| `fts.DocID`, `fts.Document`, `fts.Field` / `fts.FieldData`, `fts.DefaultField` | Import `pkg/document` and use `document.ID`, `document.Document`, `document.FieldData`, `document.DefaultField`. This includes IDs in search results, candidate lists, registries and persistence APIs. |
| `service.DocumentEncoder` and `service.QueryEncoder` methods taking `fts.Document` | Accept `document.Document` in `EncodeDocument` and `EncodeQueryDocument`. `document.FieldData.Content()` returns nonempty `Text`, otherwise `Value`. |
| `fts.FieldData.Pipeline` | Configure per-field defaults with `fts.WithFieldPipelines`. For a per-document override, call `engine.IndexWithFieldPipelines(ctx, doc, map[string]fts.Pipeline{"title": p})`. Descriptor checks still apply. |
| `svc.Search(ctx, text, k)` / `svc.SearchWithConfig(ctx, text, k, cfg)` | `svc.Search(ctx, text, k, cfg)`. Pass `index.QueryConfig{}` for defaults. |
| `svc.SearchDocuments(ctx, doc, k)` / `svc.SearchDocumentsWithConfig(ctx, doc, k, cfg)` | `svc.SearchDocument(ctx, doc, k, cfg)` accepts one structured query document. Raw `idx.Search` is unchanged. |
| `RecommendCompaction(ctx, policy)` / `CompactionRecommendation` | `SelectCompaction(ctx, policy)` returns `(index.CompactionSelection, error)` for a preview. Both index and service expose it. |
| `CompactIfNeeded(ctx, policy)` | `Compact(ctx, index.CompactOptions{Policy: &policy})` selects and applies under the same mutation gate. |
| `err := idx.Compact(ctx, options...)` (also on service) | `selection, err := idx.Compact(ctx, opts)`. Pass `index.CompactOptions{}` for full compaction or set `SegmentIDs` to an adjacent range. Policy and explicit IDs are mutually exclusive. |
| `CompactionPolicy.MergeAtSegments`, `.ReclaimAtStaleRows` | `MergeSegmentThreshold`, `StaleRowThreshold`. `MaxRebuildRows` still caps the live rows selected by policy. |
| `persistence.CompactAndSave(ctx, dst, idx, opts)` | Still available; `CompactAndSaveOptions` adds `Policy`. Use the new `CompactAndSaveService` for a model-backed service. |
| `BeforePublish` callback | Still supported by `Commit` and `Compact`. To control publication explicitly, index and service now expose `PrepareCommit(ctx) (index.PreparedChange, error)` and `PrepareCompaction(ctx, opts) (*index.PreparedChange, error)`. Use the change's `Snapshot`, defer `Close()` for a non-nil prepared change, and `Publish()` only when ready. |

**Vector store sentinels.** Update `errors.Is` checks in `pkg/vector/store`:

| Earlier name | Current name |
|---|---|
| `ErrMatrixBuilderFinalized` | `ErrSealed` |
| `ErrCorruptMatrixFile` | `ErrCorruptFile` |
| `ErrUnsupportedMatrixFileVersion` | `ErrUnsupportedVersion` |
| `ErrMatrixFileLimitExceeded` | `ErrLimitExceeded` |

The error categories and SVEC v3 bytes are unchanged. Compare against the
sentinels rather than matching diagnostic text: semantic persistence errors
now use the `semantic/persistence:` prefix.

**Compaction no-ops.** A non-nil empty `SegmentIDs` slice selects no segments;
nil IDs without a policy select all. An empty manual selection still calls
`BeforePublish` when provided; durable manual compaction still saves a new
generation. A policy skip does neither.

A durable policy skip returns `(Generation{}, nil)` without verifying `CURRENT`;
do not replace your expected token with this zero result. For explicit
preparation, `PrepareCompaction(ctx, opts)` returns `nil, nil` on a skip.
Commit enforces its segment and stale limits with at most two partial passes,
then a full fallback if needed. Soft policy rebuild caps do not limit Commit.
