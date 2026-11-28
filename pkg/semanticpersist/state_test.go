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
)

func TestRuntimeConfigWireMappingRoundTrip(t *testing.T) {
	t.Parallel()

	config, err := service.DefaultConfig(embedding.Model{
		ID: "model", Revision: "v1", Dimensions: 4, ContextTokens: 512,
		DocumentPrefix: "document: ", QueryPrefix: "query: ",
	})
	if err != nil {
		t.Fatal(err)
	}

	index, err := indexConfigFromFormat(indexConfigToFormat(config.Index))
	if err != nil {
		t.Fatal(err)
	}
	if index != config.Index {
		t.Fatalf("index config round trip = %+v, want %+v", index, config.Index)
	}
	pipeline, err := pipelineConfigFromFormat(pipelineConfigToFormat(config.Pipeline), index)
	if err != nil {
		t.Fatal(err)
	}
	if pipeline != config.Pipeline {
		t.Fatalf("pipeline config round trip = %+v, want %+v", pipeline, config.Pipeline)
	}
}

func TestSegmentStateWireMappingRoundTrip(t *testing.T) {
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
	encoded := segmentStateToFormat(state)
	decoded := segmentStateFromFormat(encoded)
	if !reflect.DeepEqual(decoded, state) {
		t.Fatalf("segment state round trip = %+v, want %+v", decoded, state)
	}

	state.LivenessWords[0] = 0
	if encoded.LivenessWords[0] != 1 {
		t.Fatal("wire state shares liveness storage with semantic state")
	}
	encoded.LivenessWords[0] = 0
	if decoded.LivenessWords[0] != 1 {
		t.Fatal("semantic state shares liveness storage with wire state")
	}
}

func TestValidateFormatStateRejectsRuntimeContractMismatch(t *testing.T) {
	t.Parallel()

	config, err := service.DefaultConfig(embedding.Model{ID: "model", Revision: "v1", Dimensions: 4, ContextTokens: 512})
	if err != nil {
		t.Fatal(err)
	}
	pipeline := pipelineConfigToFormat(config.Pipeline)
	state := generationformat.IndexState{
		ID:            [16]byte{1},
		Config:        indexConfigToFormat(config.Index),
		Pipeline:      &pipeline,
		NextSegmentID: 1,
	}

	state.Pipeline.EncodingBehaviorVersion++
	if err := validateFormatState(state); !errors.Is(err, generationformat.ErrUnsupportedVersion) {
		t.Fatalf("validateFormatState() error = %v, want ErrUnsupportedVersion", err)
	}

	state.Pipeline.EncodingBehaviorVersion = service.CurrentEncodingBehaviorVersion
	state.Config.Metric = 255
	if err := validateFormatState(state); !errors.Is(err, generationformat.ErrCorrupt) {
		t.Fatalf("validateFormatState() error = %v, want ErrCorrupt", err)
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
			name: "invalid wire metadata",
			mutate: func(candidate *semantic.CommittedIndexState) {
				candidate.Segments[0].Rows[0].VectorID = 0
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
