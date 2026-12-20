package statecodec

import (
	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/internal/binio/record"
)

// Limits contains the SSTA-specific resource budgets and the shared wire limits.
type Limits struct {
	record.Limits
	MaxVectorBytes       uint64
	MaxDimensions        int
	MaxVectors           int
	MaxSegments          int
	MaxDocuments         int
	MaxChunksPerDocument int
	MaxQueryChunks       int
	MaxEfSearch          int
	MaxVisitLimit        int
}

func encodeIndexConfig(e *record.Output, c Config) {
	e.WriteUint32(uint32(c.Dimensions))
	e.WriteUint8(binio.VectorMetricCosine)
	e.WriteUint8(0)
	e.WriteUint16(0)
	legacyLimit := min(c.MaxLiveVectors, c.MaxEfSearch)
	values := []int{
		c.MaxLiveVectors,
		c.MaxStaleVectors,
		c.MaxSegments,
		c.MaxChunksPerDocument,
		legacyLimit, // Legacy MaxResults slot.
		legacyLimit, // Legacy MaxCandidateChunks slot.
		1,           // Legacy MaxChunksPerResult slot; search returns one best chunk.
		c.MaxQueryChunks,
		c.MaxNeighbors,
		c.EfConstruction,
		c.EfSearch,
		c.MaxEfSearch,
		c.VisitLimit,
		c.MaxVisitLimit,
	}
	for _, value := range values {
		e.WriteUint32(uint32(value))
	}
	e.WriteUint64(c.Seed)
}

func decodeIndexConfig(d *record.Input) Config {
	c := Config{Dimensions: int(d.ReadUint32())}
	if d.ReadUint8() != binio.VectorMetricCosine || d.ReadUint8() != 0 || d.ReadUint16() != 0 {
		d.RejectCorrupt()
	}
	c.MaxLiveVectors = int(d.ReadUint32())
	c.MaxStaleVectors = int(d.ReadUint32())
	c.MaxSegments = int(d.ReadUint32())
	c.MaxChunksPerDocument = int(d.ReadUint32())
	legacyMaxResults := int(d.ReadUint32())
	legacyCandidates := int(d.ReadUint32())
	if legacyMaxResults < 1 || legacyMaxResults > legacyCandidates || legacyCandidates > c.MaxLiveVectors {
		d.RejectCorrupt()
	}
	// Older indices allowed multiple chunks per result. Validate the stored
	// limit before discarding it so corrupt headers are still rejected.
	if n := int(d.ReadUint32()); n < 1 || n > c.MaxChunksPerDocument {
		d.RejectCorrupt()
	}
	c.MaxQueryChunks = int(d.ReadUint32())
	c.MaxNeighbors = int(d.ReadUint32())
	c.EfConstruction = int(d.ReadUint32())
	c.EfSearch = int(d.ReadUint32())
	c.MaxEfSearch = int(d.ReadUint32())
	c.VisitLimit = int(d.ReadUint32())
	c.MaxVisitLimit = int(d.ReadUint32())
	c.Seed = d.ReadUint64()
	return c
}
