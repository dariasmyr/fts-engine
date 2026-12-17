// Package hnsw implements immutable HNSW indexes over a vector.Matrix.
// Build retains the provided in-memory matrix for the lifetime of the index.
// WriteGraph and ReadGraph stream the VHNG wire format; DecodeGraph accepts
// the same format from a byte slice. Restored indexes also search entirely in
// memory.
package hnsw
