package hnswgraph

// Uint8View provides indexed read-only access to a uint8 sequence. At panics
// when index is outside [0, Len), like direct slice indexing.
type Uint8View struct {
	values []uint8
}

// Len returns the sequence length.
func (v Uint8View) Len() int { return len(v.values) }

// At returns the value at index.
func (v Uint8View) At(index int) uint8 { return v.values[index] }

// CopyTo copies values beginning at offset into dst and returns the number of
// copied values. It panics when offset is outside [0, Len], like slice indexing.
func (v Uint8View) CopyTo(dst []uint8, offset int) int {
	return copy(dst, v.values[offset:])
}

// Uint32View provides indexed read-only access to a uint32 sequence. At panics
// when index is outside [0, Len), like direct slice indexing.
type Uint32View struct {
	values []uint32
}

// Len returns the sequence length.
func (v Uint32View) Len() int { return len(v.values) }

// At returns the value at index.
func (v Uint32View) At(index int) uint32 { return v.values[index] }

// CopyTo copies values beginning at offset into dst and returns the number of
// copied values. It panics when offset is outside [0, Len], like slice indexing.
func (v Uint32View) CopyTo(dst []uint32, offset int) int {
	return copy(dst, v.values[offset:])
}
