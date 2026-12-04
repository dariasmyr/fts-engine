package index

import (
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

type pendingBatch struct {
	additions []pendingVector
	removals  []VectorID
}

func (p pendingBatch) empty() bool {
	return len(p.additions) == 0 && len(p.removals) == 0
}

func (p *pendingBatch) reset() {
	p.additions = nil
	p.removals = nil
}

type pendingVector struct {
	row    VectorRow
	vector vector.Value
}

type vectorLocation struct {
	segment SegmentID
	ordinal vector.Ordinal
}

// documentVectors is the contiguous VectorID range owned by the current
// document version. IDs remain stable across compaction; ordinals do not.
type documentVectors struct {
	first VectorID
	count int
}

func (v documentVectors) vectorID(index int) VectorID {
	return v.first + VectorID(index)
}
