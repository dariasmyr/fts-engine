package index

// IndexID identifies one index lineage across save and restore operations.
// Segment IDs are unique only within an index lineage.
type IndexID [16]byte

// VectorID is a stable semantic vector identity. It survives compaction even
// when a vector moves to another segment ordinal.
type VectorID uint64

// SegmentID identifies one immutable physical segment.
type SegmentID uint64

// IndexVersion identifies one logical content version of the entire index.
type IndexVersion uint64

// VectorRow connects an internal vector identity with the source chunk it
// represents. Segments store these rows by local ordinal, so the ordinal
// may change when segments are compacted while VectorID and Chunk remain the
// same. For example, VectorID 42 can move from ordinal 5 to ordinal 0 without
// changing which document chunk it represents.
type VectorRow struct {
	VectorID VectorID
	Chunk    Ref
}

// SegmentMetadata describes rows and liveness independently of the physical index.
type SegmentMetadata struct {
	ID            SegmentID
	Rows          []VectorRow
	LivenessWords []uint64
}

// IndexMetadata is the committed domain state that can be checked without
// opening physical segment indexes.
type IndexMetadata struct {
	ID                   IndexID
	Config               Config
	IndexVersion         IndexVersion
	MaxAllocatedVectorID VectorID
	NextSegmentID        SegmentID
	Segments             []SegmentMetadata
}
