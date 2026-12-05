package graphcodec

import (
	"bytes"
	"crypto/sha256"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/internal/hnswgraph"
)

func FuzzDecodeGraph(f *testing.F) {
	limits := Limits{
		MaxGraphBytes: 1 << 20,
		MaxVectors:    128,
		MaxLinks:      4096,
		MaxDimensions: 128,
		MaxLevel:      63,
	}
	spec, err := vector.NewSpec(2, vector.MetricL2Squared)
	if err != nil {
		f.Fatal(err)
	}
	build := hnswgraph.BuildInfo{
		BuildVersion: 1, LevelGeneratorVersion: 1,
		MaxNeighbors: 2, LevelZeroMaxNeighbors: 4, EfConstruction: 2,
	}
	empty, err := hnswgraph.New(f.Context(), spec, build, 0, false,
		nil, []uint32{0}, nil, []uint32{0}, []uint32{0}, nil)
	if err != nil {
		f.Fatal(err)
	}
	var output bytes.Buffer
	if _, err := Write(&output, empty, binio.FileRef{Size: 1, SHA256: sha256.Sum256([]byte("vectors"))}); err != nil {
		f.Fatal(err)
	}
	f.Add(output.Bytes())
	f.Add([]byte(graphMagic))
	f.Fuzz(func(t *testing.T, data []byte) {
		decoded, metadata, err := ReadFrom(t.Context(), bytes.NewReader(data), uint64(len(data)), limits)
		if err != nil {
			return
		}
		spec, err := vector.NewSpec(int(decoded.Dimensions), vector.Metric(decoded.Metric))
		if err != nil || spec.Normalization() != vector.Normalization(decoded.Normalization) {
			return
		}
		build := hnswgraph.BuildInfo{
			BuildVersion:          decoded.Build.BuildVersion,
			LevelGeneratorVersion: decoded.Build.LevelGeneratorVersion,
			MaxNeighbors:          int(decoded.Build.MaxNeighbors),
			LevelZeroMaxNeighbors: int(decoded.Build.LevelZeroMaxNeighbors),
			EfConstruction:        int(decoded.Build.EfConstruction),
			Seed:                  decoded.Build.Seed,
		}
		runtime, err := hnswgraph.New(t.Context(), spec, build, decoded.Entry, decoded.HasEntry,
			decoded.Levels, decoded.Level0Offsets, decoded.Level0Links,
			decoded.UpperNodeOffsets, decoded.UpperLinkOffsets, decoded.UpperLinks)
		if err != nil || runtime.MaxLevel() != decoded.MaxLevel {
			return
		}
		var encoded bytes.Buffer
		written, err := Write(&encoded, runtime, decoded.Vectors)
		if err != nil {
			t.Fatal(err)
		}
		if written != metadata || !bytes.Equal(encoded.Bytes(), data) {
			t.Fatal("graph round trip changed wire bytes or metadata")
		}
	})
}
