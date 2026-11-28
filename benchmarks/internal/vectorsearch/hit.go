package vectorsearch

import (
	"github.com/dariasmyr/fts-engine/v2/benchmarks/internal/vectorsearch/exact"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

type Hit struct {
	Ordinal  vector.Ordinal
	Distance float64
}

func hnswHits(values []hnsw.Hit) []Hit {
	hits := make([]Hit, len(values))
	for i, value := range values {
		hits[i] = Hit{Ordinal: value.Ordinal, Distance: value.Distance}
	}
	return hits
}

func exactHits(values []exact.Hit) []Hit {
	hits := make([]Hit, len(values))
	for i, value := range values {
		hits[i] = Hit{Ordinal: value.Ordinal, Distance: value.Distance}
	}
	return hits
}
