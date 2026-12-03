package persistence

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence/internal/statecodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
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
	value := statecodec.IndexMetadata{
		Pipeline: &pipeline,
		IndexMetadata: index.IndexMetadata{
			Revision: index.Revision{
				ID:            index.IndexID{1},
				Config:        config.Index,
				NextSegmentID: 1,
			},
		},
	}
	data, _, err := encodeTestState(value, settings.limits.stateConfig())
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := decodeTestState(data, settings.limits.stateConfig())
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
	settings, err := newSettings(Limits{})
	if err != nil {
		t.Fatal(err)
	}
	config := newTestIndex(t).Config()
	value := statecodec.IndexMetadata{
		IndexMetadata: index.IndexMetadata{
			Revision: index.Revision{
				ID:                   index.IndexID{1},
				Config:               config,
				MaxAllocatedVectorID: 11,
				NextSegmentID:        8,
			},
			Segments: []index.SegmentMetadata{segmentMetadata},
		},
	}
	data, _, err := encodeTestState(value, settings.limits.stateConfig())
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := decodeTestState(data, settings.limits.stateConfig())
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
	snapshot := index.Snapshot{Revision: index.Revision{
		ID: index.IndexID{1}, Config: config.Index, NextSegmentID: 1,
	}}
	pipeline.EncodingBehaviorVersion++
	if _, err := prepareIndexMetadata(t.Context(), snapshot, &pipeline, DefaultLimits()); !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("prepareIndexMetadata() error = %v, want ErrUnsupportedVersion", err)
	}
	pipeline.EncodingBehaviorVersion = service.CurrentEncodingBehaviorVersion
	snapshot.Revision.Config.Metric = 255
	if _, err := prepareIndexMetadata(t.Context(), snapshot, &pipeline, DefaultLimits()); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("prepareIndexMetadata() error = %v, want ErrCorrupt", err)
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
	cfg, err := newSettings(Limits{})
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name   string
		mutate func(*index.Snapshot)
		want   error
	}{
		{
			name: "invalid reference metadata",
			mutate: func(candidate *index.Snapshot) {
				candidate.Segments[0].Rows[0].Chunk.ID = ""
			},
			want: ErrCorrupt,
		},
		{
			name: "missing physical index",
			mutate: func(candidate *index.Snapshot) {
				candidate.Segments[0].Index = nil
			},
			want: ErrCorrupt,
		},
		{
			name:   "invalid watermark",
			mutate: func(candidate *index.Snapshot) { candidate.Revision.MaxAllocatedVectorID = 0 },
			want:   ErrCorrupt,
		},
		{
			name: "duplicate segment",
			mutate: func(candidate *index.Snapshot) {
				candidate.Segments = append(candidate.Segments, candidate.Segments[0])
			},
			want: ErrCorrupt,
		},
		{
			name: "rows disagree with matrix",
			mutate: func(candidate *index.Snapshot) {
				candidate.Segments[0].Rows, candidate.Segments[0].LivenessWords = nil, nil
			},
			want: ErrCorrupt,
		},
		{
			name: "malformed liveness",
			mutate: func(candidate *index.Snapshot) {
				candidate.Segments[0].LivenessWords = []uint64{2}
			},
			want: ErrCorrupt,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			candidate, err := idx.Snapshot(ctx)
			if err != nil {
				t.Fatal(err)
			}
			tt.mutate(&candidate)
			root := filepath.Join(t.TempDir(), "store")

			if _, err := writeAndPublishGeneration(ctx, root, candidate, nil, Generation{}, cfg); !errors.Is(err, tt.want) {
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
	indexMetadata, err := idx.Snapshot(ctx)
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

			config := indexMetadata.Revision.Config
			test.mutate(&config)
			if err := index.ValidateSegmentCompatibility(indexMetadata.Segments[0].Index, config, len(indexMetadata.Segments[0].Rows)); !errors.Is(err, index.ErrInvalidSegment) {
				t.Fatalf("ValidateSegmentCompatibility() error = %v, want index.ErrInvalidSegment", err)
			}
		})
	}
}

func encodeTestState(value statecodec.IndexMetadata, limits statecodec.Config) ([]byte, binio.FileRef, error) {
	state, err := statecodec.PrepareState(value, limits)
	if err != nil {
		return nil, binio.FileRef{}, err
	}
	var data bytes.Buffer
	ref, err := state.Write(context.Background(), &data)
	return data.Bytes(), ref, err
}
func decodeTestState(data []byte, limits statecodec.Config) (statecodec.IndexMetadata, error) {
	return statecodec.ReadState(context.Background(), bytes.NewReader(data), binio.FileRef{Size: uint64(len(data)), SHA256: sha256.Sum256(data)}, limits)
}
