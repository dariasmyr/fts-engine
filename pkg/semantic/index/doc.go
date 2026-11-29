// Package index implements a mutable document-level semantic index over
// chunk embeddings. Mutations are staged until Commit publishes an immutable
// IndexView; search runs only against committed views. CommittedData returns metadata
// and matching immutable HNSW indexes. It rejects pending mutations.
// Commit's optional callback lets an external operation accept a prepared version
// before its view becomes searchable. Physical ANN storage is
// segmented and may be compacted without changing semantic identities. Index
// operations are in-memory only; package semanticpersist provides durable
// filesystem persistence. Document and query encoding live in semantic/encoding,
// while semantic/service coordinates encoders with an Index.
package index
