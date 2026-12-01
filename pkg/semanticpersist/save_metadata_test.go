package semanticpersist

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/ssta"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

func TestPersistedConfigRoundTrip(t *testing.T) {
	t.Parallel()

	config, err := service.DefaultConfig(embedding.Model{
		ID: "model", Revision: "v1", Dimensions: 4, ContextTokens: 512,
		DocumentPrefix: "document: ", QueryPrefix: "query: ",
	})
	if err != nil {
		t.Fatal(err)
	}

	settings, err := storage.NewSettings(storage.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	pipeline := config.Pipeline
	value := ssta.IndexMetadata{
		Pipeline: &pipeline,
		IndexMetadata: index.IndexMetadata{
			ID:            index.IndexID{1},
			Config:        config.Index,
			NextSegmentID: 1,
		},
	}
	data, _, err := ssta.EncodeState(value, settings.Limits.StateConfig())
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := ssta.DecodeState(data, settings.Limits.StateConfig())
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Config != config.Index || decoded.Pipeline == nil || *decoded.Pipeline != config.Pipeline {
		t.Fatalf("persisted config round trip = %+v/%+v, want %+v/%+v", decoded.Config, decoded.Pipeline, config.Index, config.Pipeline)
	}
}

func TestPersistedSegmentMetadataRoundTrip(t *testing.T) {
	t.Parallel()

	segmentMetadata := index.SegmentMetadata{
		ID: 7,
		Rows: []index.VectorRow{{
			VectorID: 11,
			Chunk: index.Ref{
				ID: "chunk", DocID: fts.DocID("doc"), Field: "body", Ordinal: 2, StartByte: 3, EndByte: 9,
			},
		}},
		LivenessWords: []uint64{1},
	}
	settings, err := storage.NewSettings(storage.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	config := newTestIndex(t).Config()
	value := ssta.IndexMetadata{
		IndexMetadata: index.IndexMetadata{
			ID:                   index.IndexID{1},
			Config:               config,
			MaxAllocatedVectorID: 11,
			NextSegmentID:        8,
			Segments:             []index.SegmentMetadata{segmentMetadata},
		},
	}
	data, _, err := ssta.EncodeState(value, settings.Limits.StateConfig())
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := ssta.DecodeState(data, settings.Limits.StateConfig())
	if err != nil {
		t.Fatal(err)
	}
	got := decoded.Segments[0]
	if !reflect.DeepEqual(got, segmentMetadata) {
		t.Fatalf("segment state round trip = %+v, want %+v", got, segmentMetadata)
	}
}

func TestValidatePersistedConfigRejectsRuntimeContractMismatch(t *testing.T) {
	t.Parallel()

	config, err := service.DefaultConfig(embedding.Model{ID: "model", Revision: "v1", Dimensions: 4, ContextTokens: 512})
	if err != nil {
		t.Fatal(err)
	}
	pipeline := config.Pipeline
	metadata := ssta.IndexMetadata{
		Pipeline: &pipeline,
		IndexMetadata: index.IndexMetadata{
			ID:            index.IndexID{1},
			Config:        config.Index,
			NextSegmentID: 1,
		},
	}

	metadata.Pipeline.EncodingBehaviorVersion++
	if _, err := prepareIndexMetadata(t.Context(), metadata.IndexMetadata, nil, metadata.Pipeline, storage.DefaultLimits()); !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("validatePersistedConfig() error = %v, want ErrUnsupportedVersion", err)
	}

	metadata.Pipeline.EncodingBehaviorVersion = service.CurrentEncodingBehaviorVersion
	metadata.Config.Metric = 255
	if _, err := prepareIndexMetadata(t.Context(), metadata.IndexMetadata, nil, metadata.Pipeline, storage.DefaultLimits()); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("validatePersistedConfig() error = %v, want ErrCorrupt", err)
	}
}

func TestSaveChecksStateSizeBeforeStaleGeneration(t *testing.T) {
	t.Parallel()
	root := filepath.Join(t.TempDir(), "store")
	idx := newTestIndex(t)
	_, err := Save(t.Context(), root, idx, SaveOptions{
		ExpectedCurrentGeneration: &Generation{ID: 1},
		Limits:                    Limits{MaxFileBytes: 64}, // Too small for even empty SSTA, but valid settings.
	})
	if !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("Save() error = %v, want ErrLimitExceeded before ErrStaleGeneration", err)
	}
	if _, err := os.Lstat(root); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("storage root error = %v, want os.ErrNotExist", err)
	}
}

func TestSaveValidatesRevisionBeforeCreatingStorage(t *testing.T) {
	ctx := context.Background()
	idx := newTestIndex(t)
	addTestDocumentSegment(t, ctx, idx, "doc", []float32{1, 2})
	metadata, segmentIndexes, err := idx.CommittedData(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := storage.NewSettings(storage.Limits{})
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name   string
		mutate func(*index.IndexMetadata, *[]*hnsw.Index)
		want   error
	}{
		{
			name: "invalid reference metadata",
			mutate: func(candidate *index.IndexMetadata, _ *[]*hnsw.Index) {
				candidate.Segments[0].Rows[0].Chunk.ID = ""
			},
			want: ErrCorrupt,
		},
		{
			name: "missing physical index",
			mutate: func(_ *index.IndexMetadata, indexes *[]*hnsw.Index) {
				(*indexes)[0] = nil
			},
			want: ErrCorrupt,
		},
		{
			name:   "missing physical entry",
			mutate: func(_ *index.IndexMetadata, indexes *[]*hnsw.Index) { (*indexes) = nil },
			want:   ErrCorrupt,
		},
		{
			name:   "invalid watermark",
			mutate: func(candidate *index.IndexMetadata, _ *[]*hnsw.Index) { candidate.MaxAllocatedVectorID = 0 },
			want:   ErrCorrupt,
		},
		{
			name: "duplicate segment",
			mutate: func(candidate *index.IndexMetadata, _ *[]*hnsw.Index) {
				candidate.Segments = append(candidate.Segments, candidate.Segments[0])
			},
			want: ErrCorrupt,
		},
		{
			name: "rows disagree with matrix",
			mutate: func(candidate *index.IndexMetadata, _ *[]*hnsw.Index) {
				candidate.Segments[0].Rows, candidate.Segments[0].LivenessWords = nil, nil
			},
			want: ErrCorrupt,
		},
		{
			name: "malformed liveness",
			mutate: func(candidate *index.IndexMetadata, _ *[]*hnsw.Index) {
				candidate.Segments[0].LivenessWords = []uint64{2}
			},
			want: ErrCorrupt,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			candidate := metadata
			candidate.Segments = slices.Clone(metadata.Segments)
			indexes := slices.Clone(segmentIndexes)
			candidate.Segments[0].Rows = append([]index.VectorRow(nil), metadata.Segments[0].Rows...)
			tt.mutate(&candidate, &indexes)
			root := filepath.Join(t.TempDir(), "store")

			if _, err := writeAndPublishGeneration(ctx, root, candidate, indexes, nil, Generation{}, cfg); !errors.Is(err, tt.want) {
				t.Fatalf("writeAndPublishGeneration() error = %v, want %v", err, tt.want)
			}
			if _, err := os.Stat(root); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("storage root error = %v, want os.ErrNotExist", err)
			}
		})
	}
}

func TestValidateSegmentCompatibility(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	idx := newTestIndex(t)
	addTestDocumentSegment(t, ctx, idx, "doc", []float32{1, 2})
	indexMetadata, segmentIndexes, err := idx.CommittedData(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name   string
		mutate func(*index.Config)
	}{
		{
			name: "dimensions",
			mutate: func(config *index.Config) {
				config.Dimensions++
			},
		},
		{
			name: "metric",
			mutate: func(config *index.Config) {
				config.Metric = vector.MetricCosine
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			config := indexMetadata.Config
			test.mutate(&config)
			if err := index.ValidateSegmentCompatibility(segmentIndexes[0], config, len(indexMetadata.Segments[0].Rows)); !errors.Is(err, index.ErrInvalidSegment) {
				t.Fatalf("ValidateSegmentCompatibility() error = %v, want index.ErrInvalidSegment", err)
			}
		})
	}
}
