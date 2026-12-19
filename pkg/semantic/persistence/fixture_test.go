package persistence

import (
	"context"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/chunk"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/encoding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

type modelFixture struct {
	Index    index.Config
	Pipeline encoding.PipelineContract
}

func fixtureConfig(model embedding.Model) (modelFixture, error) {
	cfg, err := (index.Config{
		Dimensions: model.Dimensions,
		Operational: index.OperationalLimits{
			Capacity:  index.CapacityLimits{MaxLiveVectors: 1000},
			Ingestion: index.IngestionLimits{MaxChunksPerDocument: 64},
			Search:    index.SearchLimits{MaxResults: 20, MaxCandidateChunks: 200, MaxChunksPerResult: 3},
		},
	}).NormalizeForNew()
	if err != nil {
		return modelFixture{}, err
	}
	pipeline, err := (encoding.PipelineContract{
		Model:                   model,
		Chunking:                chunk.Config{TargetBytes: 16, MaxBytes: 32},
		EncodingBehaviorVersion: encoding.CurrentEncodingBehaviorVersion,
	}).NormalizeForNew(cfg)
	return modelFixture{cfg, pipeline}, err
}

func testStore(t *testing.T, root string) *Store {
	t.Helper()
	s, err := Create(t.Context(), root, newTestIndex(t).Config(), CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func openTestRoot(t *testing.T, root string) *Store {
	t.Helper()
	s, err := Open(t.Context(), root, OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// Codec and filesystem tests need arbitrary detached states, including
// invalid revisions and repeated identical generations unreachable via Commit.
type fixtureOptions struct {
	ExpectedCurrentGeneration *Generation
	Limits                    Limits
	Pipeline                  *encoding.PipelineContract
}

func writeFixture(ctx context.Context, root string, idx *index.Index, o fixtureOptions) (Generation, error) {
	cfg, err := newSettings(o.Limits)
	if err != nil {
		return Generation{}, err
	}
	snap, err := idx.Snapshot(ctx)
	if err != nil {
		return Generation{}, err
	}
	return saveSnapshot(ctx, root, snap, o.Pipeline, *o.ExpectedCurrentGeneration, cfg)
}

func saveSnapshot(ctx context.Context, root string, snap index.Snapshot, pipeline *encoding.PipelineContract, base Generation, cfg settings) (Generation, error) {
	rows := func(yield func(index.VectorID, vector.Vector) bool) {
		for _, seg := range snap.Segments {
			for j, row := range seg.Rows {
				v, err := seg.Index.Vectors().(*vector.Float32Matrix).Row(vector.Ordinal(j))
				if err != nil {
					panic(err)
				}
				if !yield(row.VectorID, v) {
					return
				}
			}
		}
	}
	store := &Store{root: root, cfg: cfg}
	return store.writeRows(ctx, snap, pipeline, base, readSaveBase, rows)
}

type fixtureReadOptions struct {
	Limits         Limits
	Representation vector.Representation
}
type fixtureState struct {
	Index      *index.Index
	Generation Generation
}

func readFixture(ctx context.Context, root string, o fixtureReadOptions) (fixtureState, error) {
	cfg, err := loadSettings(ctx, root, o.Limits)
	if err != nil {
		return fixtureState{}, err
	}
	state, err := withLockedDirectory(root, requireExisting, cfg, func(d *lockedDirectory) (fixtureState, error) {
		g, err := readCurrentGeneration(ctx, d.layout, d.limits)
		if err != nil {
			return fixtureState{}, err
		}
		idx, _, err := d.restoreIndex(ctx, g, o.Representation)
		if err != nil {
			return fixtureState{}, err
		}
		return fixtureState{idx, g.locator()}, nil
	})
	if err != nil {
		return fixtureState{}, err
	}
	return state, nil
}
