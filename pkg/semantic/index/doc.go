// Package index implements a mutable document-level semantic index over
// chunk embeddings. Mutations are staged until Commit publishes an immutable
// IndexView; search runs only against committed views. Snapshot pairs detached segment metadata
// with the corresponding immutable HNSW index. It rejects pending mutations.
// Commit and Compact save through an optional Persistence bound once at New or
// Restore. Without it neither operation constructs a snapshot. Physical ANN storage is
// segmented and may be compacted without changing semantic identities.
// Document and query encoding live in semantic/encoding,
// while semantic/service coordinates encoders with an Index.
package index
