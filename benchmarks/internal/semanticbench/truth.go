package semanticbench

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func writeDatasetManifest(ctx context.Context, dir string, depth int) (string, error) {
	d, hashes, err := readInputs(dir, true)
	if err != nil {
		return "", err
	}
	if depth < 1 || depth > len(d.Documents) {
		return "", fmt.Errorf("depth=%d, want 1..%d", depth, len(d.Documents))
	}
	truth, err := exactDocuments(ctx, d, depth)
	if err != nil {
		return "", err
	}
	m := manifest{Version: 1, SHA256: hashes, Depth: depth, Truth: truth}
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return "", err
	}
	path := filepath.Join(dir, "dataset.json")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return "", err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return "", err
	}
	if err := f.Close(); err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", sha256.Sum256(data)), nil
}

func exactDocuments(ctx context.Context, d *dataset, depth int) ([][]document.ID, error) {
	spec, err := vector.NewSpec(d.Dimensions)
	if err != nil {
		return nil, err
	}
	var rows [][]float32
	for _, doc := range d.Documents {
		for _, chunk := range doc {
			rows = append(rows, chunk.Embedding)
		}
	}
	matrix, err := vector.NewFloat32Matrix(spec, rows)
	if err != nil {
		return nil, err
	}
	type neighbor struct {
		id       document.ID
		distance float64
	}
	compare := func(a, b neighbor) int {
		return cmp.Or(cmp.Compare(a.distance, b.distance), cmp.Compare(a.id, b.id))
	}
	truth := make([][]document.ID, len(d.Queries))
	for i, query := range d.Queries {
		prepared := make([]vector.Query, len(query))
		for j, raw := range query {
			v, err := spec.Prepare(raw)
			if err != nil {
				return nil, err
			}
			prepared[j] = vector.NewQuery(v)
		}
		top := make([]neighbor, 0, depth+1)
		row := 0
		for _, doc := range d.Documents {
			// A document competes for exactly one place, regardless of chunk count.
			best := math.Inf(1)
			for range doc {
				if row%1024 == 0 {
					if err := ctx.Err(); err != nil {
						return nil, err
					}
				}
				ordinals := [4]vector.Ordinal{vector.Ordinal(row)}
				for j := range prepared {
					distances, err := matrix.DistanceQuery(&prepared[j], ordinals, 1)
					if err != nil {
						return nil, err
					}
					best = min(best, distances[0])
				}
				row++
			}
			if len(top) == depth && best > top[depth-1].distance {
				continue
			}
			hit := neighbor{doc[0].Ref.DocID, best}
			pos, _ := slices.BinarySearchFunc(top, hit, compare)
			top = slices.Insert(top, pos, hit)
			top = top[:min(depth, len(top))]
		}
		for _, hit := range top {
			truth[i] = append(truth[i], hit.id)
		}
	}
	return truth, nil
}
