package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

// The same HNSW build and search work with either in-memory representation.
func main() {
	mode := flag.String("representation", "float32", "row storage: float32 or int8")
	flag.Parse()
	var representation vector.Representation
	switch *mode {
	case "float32":
		representation = vector.Float32
	case "int8":
		representation = vector.Int8
	default:
		fmt.Fprintf(os.Stderr, "unknown representation %q: use float32 or int8\n", *mode)
		os.Exit(2)
	}

	ctx := context.Background()
	spec, err := vector.NewSpec(2)
	must(err)
	vectors, err := vector.NewMatrix(spec, [][]float32{
		{1, 1},
		{1, 0},
		{0, 2},
	}, representation)
	must(err)

	index, err := hnsw.Build(ctx, vectors, hnsw.Config{
		Build:  hnsw.BuildConfig{MaxNeighbors: 2, EfConstruction: 4, Seed: 1},
		Search: hnsw.SearchConfig{EfSearch: 3, VisitLimit: 3},
	})
	must(err)

	result, err := index.Search(ctx, []float32{0.9, 0}, 2, hnsw.QueryConfig{})
	must(err)
	for _, hit := range result.Hits {
		fmt.Printf("ordinal=%d distance=%.2f\n", hit.Ordinal, hit.Distance)
	}
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}
