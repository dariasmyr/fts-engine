// Package hnswformat encodes and decodes the vector side of immutable HNSW
// segment files.
//
// The SVEC format includes the semantic search maxK policy and therefore does
// not belong to the general vector package. The graph format is owned by
// vector/hnsw. Filesystem object lifecycle remains in semanticpersist.
package hnswformat
