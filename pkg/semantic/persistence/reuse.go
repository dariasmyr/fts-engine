package persistence

import (
	"os"
	"sync/atomic"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence/internal/generationcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

// ReuseCache remembers verified physical identities for one generation. Pass
// the same cache to Load and subsequent saves. Its zero value is ready to use;
// a cache must not be copied after first use. It never substitutes for reading
// and verifying both files on disk.
type ReuseCache struct {
	last atomic.Pointer[generationProof]
}

type generationProof struct {
	root     os.FileInfo
	lineage  index.IndexID
	manifest generationcodec.FileRef
	segments map[index.SegmentID]segmentProof
}

type segmentProof struct {
	identity hnsw.Identity
	ref      generationcodec.SegmentRef
}

func (c *ReuseCache) begin(root string, id index.IndexID) *generationProof {
	if c == nil {
		return nil
	}
	info, err := os.Stat(root)
	if err != nil {
		// No proof if filesystem identity is unavailable.
		return nil
	}
	return &generationProof{root: info, lineage: id, segments: make(map[index.SegmentID]segmentProof)}
}

func (c *ReuseCache) previous(next *generationProof, current generationDescriptor) *generationProof {
	if next == nil {
		return nil
	}
	p := c.last.Load()
	if p == nil || p.manifest != current.manifestRef || p.lineage != next.lineage || !os.SameFile(p.root, next.root) {
		return nil
	}
	return p
}

func (p *generationProof) matches(id index.SegmentID, graph *hnsw.Index, ref generationcodec.SegmentRef) bool {
	if p == nil {
		return false
	}
	proof, ok := p.segments[id]
	return ok && proof.ref == ref && proof.identity == graph.Identity()
}

func (p *generationProof) remember(id index.SegmentID, graph *hnsw.Index, ref generationcodec.SegmentRef) {
	if p != nil {
		p.segments[id] = segmentProof{graph.Identity(), ref}
	}
}

func (c *ReuseCache) finish(p *generationProof, err error) {
	if c != nil {
		if err != nil {
			p = nil
		}
		c.last.Store(p)
	}
}
