package semanticpersist

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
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

	settings, err := newSettings(Limits{})
	if err != nil {
		t.Fatal(err)
	}
	pipeline := config.Pipeline
	value := generationformat.IndexState{
		ID:            semantic.IndexID{1},
		Config:        config.Index,
		Pipeline:      &pipeline,
		NextSegmentID: 1,
	}
	data, _, err := generationformat.EncodeState(value, generationFormatConfig(settings.limits))
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := generationformat.DecodeState(data, generationFormatConfig(settings.limits))
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Config != config.Index || decoded.Pipeline == nil || *decoded.Pipeline != config.Pipeline {
		t.Fatalf("persisted config round trip = %+v/%+v, want %+v/%+v", decoded.Config, decoded.Pipeline, config.Index, config.Pipeline)
	}
}

func TestPersistedSegmentMetadataRoundTrip(t *testing.T) {
	t.Parallel()

	state := semantic.SegmentState{
		ID: 7,
		Rows: []semantic.VectorRow{{
			VectorID: 11,
			Chunk: semantic.Ref{
				ID: "chunk", DocID: fts.DocID("doc"), Field: "body", Ordinal: 2, StartByte: 3, EndByte: 9,
			},
		}},
		LivenessWords: []uint64{1},
	}
	settings, err := newSettings(Limits{})
	if err != nil {
		t.Fatal(err)
	}
	config := newTestIndex(t).Config()
	value := generationformat.IndexState{
		ID:                   semantic.IndexID{1},
		Config:               config,
		MaxAllocatedVectorID: 11,
		NextSegmentID:        8,
		Segments: []generationformat.SegmentState{{
			ID: state.ID, Rows: state.Rows, LivenessWords: state.LivenessWords,
		}},
	}
	data, _, err := generationformat.EncodeState(value, generationFormatConfig(settings.limits))
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := generationformat.DecodeState(data, generationFormatConfig(settings.limits))
	if err != nil {
		t.Fatal(err)
	}
	got := semantic.SegmentState{
		ID: decoded.Segments[0].ID, Rows: decoded.Segments[0].Rows, LivenessWords: decoded.Segments[0].LivenessWords,
	}
	if !reflect.DeepEqual(got, state) {
		t.Fatalf("segment state round trip = %+v, want %+v", got, state)
	}
}

func TestValidatePersistedConfigRejectsRuntimeContractMismatch(t *testing.T) {
	t.Parallel()

	config, err := service.DefaultConfig(embedding.Model{ID: "model", Revision: "v1", Dimensions: 4, ContextTokens: 512})
	if err != nil {
		t.Fatal(err)
	}
	pipeline := config.Pipeline
	state := generationformat.IndexState{
		ID:            semantic.IndexID{1},
		Config:        config.Index,
		Pipeline:      &pipeline,
		NextSegmentID: 1,
	}

	state.Pipeline.EncodingBehaviorVersion++
	if err := validatePersistedConfig(state); !errors.Is(err, generationformat.ErrUnsupportedVersion) {
		t.Fatalf("validatePersistedConfig() error = %v, want ErrUnsupportedVersion", err)
	}

	state.Pipeline.EncodingBehaviorVersion = service.CurrentEncodingBehaviorVersion
	state.Config.Metric = 255
	if err := validatePersistedConfig(state); !errors.Is(err, generationformat.ErrCorrupt) {
		t.Fatalf("validatePersistedConfig() error = %v, want ErrCorrupt", err)
	}
}

func TestSaveValidatesCommittedStateBeforeCreatingStorage(t *testing.T) {
	ctx := context.Background()
	index := newTestIndex(t)
	addTestDocumentSegment(t, ctx, index, "doc", []float32{1, 2})
	state, err := index.ExportState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := newSettings(Limits{})
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name   string
		mutate func(*semantic.CommittedIndexState)
		want   error
	}{
		{
			name: "invalid reference metadata",
			mutate: func(candidate *semantic.CommittedIndexState) {
				candidate.Segments[0].Rows[0].Chunk.ID = ""
			},
			want: ErrCorrupt,
		},
		{
			name: "missing physical index",
			mutate: func(candidate *semantic.CommittedIndexState) {
				candidate.Segments[0].Index = nil
			},
			want: ErrLimitExceeded,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			candidate := *state
			candidate.Segments = append([]semantic.SegmentState(nil), state.Segments...)
			candidate.Segments[0].Rows = append([]semantic.VectorRow(nil), state.Segments[0].Rows...)
			tt.mutate(&candidate)
			root := filepath.Join(t.TempDir(), "store")

			if _, err := saveCommittedState(ctx, root, &candidate, nil, 0, cfg); !errors.Is(err, tt.want) {
				t.Fatalf("saveCommittedState() error = %v, want %v", err, tt.want)
			}
			if _, err := os.Stat(root); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("storage root error = %v, want os.ErrNotExist", err)
			}
		})
	}
}

func TestValidateSegmentIndexChecksPhysicalConfigCompatibility(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	index := newTestIndex(t)
	addTestDocumentSegment(t, ctx, index, "doc", []float32{1, 2})
	state, err := index.ExportState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	settings, err := newSettings(Limits{})
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name   string
		mutate func(*semantic.IndexConfig)
	}{
		{
			name: "dimensions",
			mutate: func(config *semantic.IndexConfig) {
				config.Dimensions++
			},
		},
		{
			name: "metric",
			mutate: func(config *semantic.IndexConfig) {
				config.Metric = vector.MetricCosine
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			config := state.Config
			test.mutate(&config)
			if err := validateSegmentIndex(state.Segments[0].Index, config, settings.limits); !errors.Is(err, ErrLimitExceeded) {
				t.Fatalf("validateSegmentIndex() error = %v, want ErrLimitExceeded", err)
			}
		})
	}
}
