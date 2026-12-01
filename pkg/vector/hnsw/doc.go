// Package hnsw implements immutable HNSW indexes over matrix.Matrix.
// Build retains the provided in-memory matrix for the lifetime of the index.
// WriteGraph and ReadGraphFrom stream the VHNG wire format; ReadGraph accepts
// the same format from a byte slice. Restored indexes also search entirely in
// memory.
package hnsw
