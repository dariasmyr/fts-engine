// Package index implements a mutable document-level semantic index over
// chunk embeddings. Mutations are staged until Commit publishes an immutable
// IndexView; search runs only against committed views. Snapshot pairs detached segment metadata
// with the corresponding immutable HNSW index. It rejects pending mutations.
// Commit's optional callback lets an external operation accept a prepared version
// before its view becomes searchable. Physical ANN storage is
// segmented and may be compacted without changing semantic identities. Index
// operations are in-memory only; package semantic/persistence provides durable
// filesystem persistence. Document and query encoding live in semantic/encoding,
// while semantic/service coordinates encoders with an Index.
package index
