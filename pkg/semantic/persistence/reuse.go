package persistence

import (
	"os"
	"sync/atomic"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence/internal/manifestcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

// ReuseCache remembers verified physical identities for one generation. Pass
// the same cache to Load and subsequent saves. Its zero value is ready to use;
// a cache must not be copied after first use. It never substitutes for reading
// and verifying both files on disk.
type ReuseCache struct {
	generation atomic.Pointer[cachedGeneration]
}

// Built privately during Save or Load, then published as an immutable unit.
type cachedGeneration struct {
	root     os.FileInfo
	lineage  index.IndexID
	manifest manifestcodec.FileRef
	segments map[index.SegmentID]cachedSegment
}

type cachedSegment struct {
	identity hnsw.Identity
	ref      manifestcodec.SegmentRef
}

func (c *ReuseCache) newGeneration(dst string, id index.IndexID) *cachedGeneration {
	if c == nil {
		return nil
	}
	info, err := os.Stat(dst)
	if err != nil {
		// Without filesystem identity this generation cannot be cached.
		return nil
	}
	return &cachedGeneration{root: info, lineage: id}
}

func (c *ReuseCache) segmentsFor(next *cachedGeneration, manifest manifestcodec.FileRef) map[index.SegmentID]cachedSegment {
	if next == nil {
		return nil
	}
	cached := c.generation.Load()
	if cached == nil || cached.manifest != manifest || cached.lineage != next.lineage || !os.SameFile(cached.root, next.root) {
		return nil
	}
	return cached.segments
}

// Both slices are in snapshot order: loadSnapshot checks the manifest count,
// and persistSegments writes one ref at the corresponding index.
func (g *cachedGeneration) recordSegments(manifest manifestcodec.FileRef, segments []index.SegmentSnapshot, refs []manifestcodec.SegmentRef) {
	if g == nil {
		return
	}
	g.manifest = manifest
	g.segments = make(map[index.SegmentID]cachedSegment, len(segments))
	for i, segment := range segments {
		g.segments[segment.ID] = cachedSegment{identity: segment.Index.Identity(), ref: refs[i]}
	}
}

func (c *ReuseCache) update(next *cachedGeneration, err error) {
	if c != nil {
		if err != nil {
			next = nil
		}
		c.generation.Store(next)
	}
}
