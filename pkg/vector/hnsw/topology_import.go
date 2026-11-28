package hnsw

import (
	"github.com/dariasmyr/fts-engine/v2/internal/hnswmodel"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// NewFromTopology creates an immutable in-memory index from trusted,
// repository-internal topology data and takes ownership of its slices. The
// caller must not retain or mutate the data after this call. Durable decoders
// must validate untrusted input before calling NewFromTopology.
func NewFromTopology(data hnswmodel.TopologyData, vectors *vector.Matrix, config Config) (*Index, error) {
	spec, err := vector.NewSpec(data.Dimensions, data.Metric)
	if err != nil || spec.Normalization() != data.Normalization || vectors == nil || vectors.Spec() != spec {
		return nil, ErrInvalidSource
	}
	build := BuildConfig{
		MaxNeighbors:   data.MaxNeighbors,
		EfConstruction: data.EfConstruction,
		Seed:           data.Seed,
	}
	if err := config.Validate(); err != nil || config.Build != build ||
		data.LevelZeroMaxNeighbors != data.MaxNeighbors*2 ||
		data.BuildVersion == 0 || data.BuildVersion > buildVersion ||
		data.LevelGeneratorVersion != levelGeneratorVersion {
		return nil, errInvalidGraph
	}

	t := topology{
		build: buildInfo{
			buildVersion:          data.BuildVersion,
			levelGeneratorVersion: data.LevelGeneratorVersion,
			maxNeighbors:          data.MaxNeighbors,
			levelZeroMaxNeighbors: data.LevelZeroMaxNeighbors,
			efConstruction:        data.EfConstruction,
			seed:                  data.Seed,
		},
		levels:           data.Levels,
		entry:            data.Entry,
		hasEntry:         data.HasEntry,
		level0Offsets:    data.Level0Offsets,
		level0Neighbors:  data.Level0Links,
		upperNodeOffsets: data.UpperNodeOffsets,
		upperLinkOffsets: data.UpperLinkOffsets,
		upperNeighbors:   data.UpperLinks,
	}
	return newIndex(t, vectors, config)
}
