package ssta

import (
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/recordcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// Config contains the SSTA-specific resource budgets and the shared wire limits.
type Config struct {
	recordcodec.Limits
	MaxVectorBytes       uint64
	MaxDimensions        int
	MaxVectors           int
	MaxSegments          int
	MaxDocuments         int
	MaxChunksPerDocument int
	MaxQueryChunks       int
	MaxK                 int
	MaxEfSearch          int
	MaxVisitLimit        int
}

func encodeIndexConfig(e *recordcodec.Encoder, c index.Config) {
	e.WriteUint32(uint32(c.Dimensions))
	e.WriteUint8(uint8(c.Metric))
	e.WriteUint8(0)
	e.WriteUint16(0)
	values := []int{
		c.Operational.Capacity.MaxLiveVectors,
		c.Operational.Capacity.MaxStaleVectors,
		c.Operational.Capacity.MaxSegments,
		c.Operational.Ingestion.MaxChunksPerDocument,
		c.Operational.Search.MaxResults,
		c.Operational.Search.MaxCandidateChunks,
		c.Operational.Search.MaxChunksPerResult,
		c.Operational.Search.MaxQueryChunks,
		c.Build.MaxNeighbors,
		c.Build.EfConstruction,
		c.Operational.SearchDefaults.EfSearch,
		c.Operational.Search.MaxEfSearch,
		c.Operational.SearchDefaults.VisitLimit,
		c.Operational.Search.MaxVisitLimit,
	}
	for _, value := range values {
		e.WriteUint32(uint32(value))
	}
	e.WriteUint64(c.Build.Seed)
}

func decodeIndexConfig(d *recordcodec.Decoder) index.Config {
	c := index.Config{Dimensions: int(d.ReadUint32()), Metric: vector.Metric(d.ReadUint8())}
	if d.ReadUint8() != 0 || d.ReadUint16() != 0 {
		d.RejectCorrupt()
	}
	c.Operational.Capacity = index.CapacityLimits{
		MaxLiveVectors: int(d.ReadUint32()), MaxStaleVectors: int(d.ReadUint32()), MaxSegments: int(d.ReadUint32()),
	}
	c.Operational.Ingestion.MaxChunksPerDocument = int(d.ReadUint32())
	c.Operational.Search = index.SearchLimits{
		MaxResults: int(d.ReadUint32()), MaxCandidateChunks: int(d.ReadUint32()),
		MaxChunksPerResult: int(d.ReadUint32()), MaxQueryChunks: int(d.ReadUint32()),
	}
	c.Build.MaxNeighbors = int(d.ReadUint32())
	c.Build.EfConstruction = int(d.ReadUint32())
	c.Operational.SearchDefaults.EfSearch = int(d.ReadUint32())
	c.Operational.Search.MaxEfSearch = int(d.ReadUint32())
	c.Operational.SearchDefaults.VisitLimit = int(d.ReadUint32())
	c.Operational.Search.MaxVisitLimit = int(d.ReadUint32())
	c.Build.Seed = d.ReadUint64()
	return c
}
