// Package statecodec reads and writes SSTA records independently of the index
// and the filesystem. Only the header and one row at a time cross the boundary.
package statecodec

// Header holds the persisted fields, excluding the in-memory representation.
type Header struct {
	ID                   [16]byte
	Config               Config
	Pipeline             *Pipeline
	IndexVersion         uint64
	MaxAllocatedVectorID uint64
	NextSegmentID        uint64
	SegmentCount         int
}

type Config struct {
	Dimensions           int
	MaxLiveVectors       int
	MaxStaleVectors      int
	MaxSegments          int
	MaxChunksPerDocument int
	MaxResults           int
	MaxCandidateChunks   int
	MaxChunksPerResult   int
	MaxQueryChunks       int
	MaxNeighbors         int
	EfConstruction       int
	EfSearch             int
	MaxEfSearch          int
	VisitLimit           int
	MaxVisitLimit        int
	Seed                 uint64
}

type Pipeline struct {
	ID, Revision, DocumentPrefix, QueryPrefix      string
	Dimensions, ContextTokens                      int
	TargetBytes, MaxBytes, OverlapBytes, MaxFields int
	EncodingBehaviorVersion                        uint32
	MaxSourceBytes, MaxEmbeddingBytes              uint64
}

type Segment struct {
	ID            uint64
	RowCount      int
	LivenessWords []uint64
}

type Row struct {
	VectorID              uint64
	ChunkID, DocID, Field string
	Ordinal               uint32
	StartByte, EndByte    uint64
}

// Source borrows the caller's segments for sizing and writing.
type Source interface {
	Header() Header
	Segment(i int) Segment
	Row(segment, ordinal int) Row
}

// Destination receives checked counts before allocating segment and row slices.
// The decoder reads back the result for final budget validation. Discard all
// partial state on error, including errors from the final integrity check.
type Destination interface {
	Source
	Init(Header)
	InitSegment(i int, segment Segment)
	SetRow(segment, ordinal int, row Row)
}
