package index

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/statecodec"
)

func TestPersistedConfigRoundTrip(t *testing.T) {
	t.Parallel()

	config, err := fixtureConfig(embedding.Model{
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
	value := storedState{
		Pipeline: &pipeline,
		indexMetadata: indexMetadata{
			indexRevision: indexRevision{
				ID:            IndexID{1},
				Config:        config.Index,
				NextSegmentID: 1,
			},
		},
	}
	data, _, err := encodeState(value, settings.limits.stateConfig())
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

	segment := segmentMetadata{
		ID: 7,
		Rows: []vectorRow{{
			VectorID: 11,
			Chunk: Ref{
				ID: "chunk", DocID: document.ID("doc"), Field: "body", Ordinal: 2, StartByte: 3, EndByte: 9,
			},
		}},
		LivenessWords: []uint64{1},
	}
	settings, err := newSettings(Limits{})
	if err != nil {
		t.Fatal(err)
	}
	config := newStoreTestIndex(t).Config()
	value := storedState{
		indexMetadata: indexMetadata{
			indexRevision: indexRevision{
				ID:                   IndexID{1},
				Config:               config,
				MaxAllocatedVectorID: 11,
				NextSegmentID:        8,
			},
			Segments: []segmentMetadata{segment},
		},
	}
	data, _, err := encodeState(value, settings.limits.stateConfig())
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := decodeTestState(data, settings.limits.stateConfig())
	if err != nil {
		t.Fatal(err)
	}
	got := decoded.Segments[0]
	if !reflect.DeepEqual(got, segment) {
		t.Fatalf("segment state round trip = %+v, want %+v", got, segment)
	}
}

func TestValidatePersistedConfigRejectsRuntimeContractMismatch(t *testing.T) {
	t.Parallel()

	config, err := fixtureConfig(embedding.Model{ID: "model", Revision: "v1", Dimensions: 4, ContextTokens: 512})
	if err != nil {
		t.Fatal(err)
	}
	pipeline := config.Pipeline
	snapshot := indexSnapshot{Revision: indexRevision{
		ID: IndexID{1}, Config: config.Index, NextSegmentID: 1,
	}}
	pipeline.EncodingBehaviorVersion++
	if _, err := prepareState(t.Context(), snapshot, &pipeline, DefaultLimits()); !errors.Is(err, ErrUnsupportedEncodingBehavior) || errors.Is(err, ErrCorrupt) {
		t.Fatalf("prepareState() error = %v, want unsupported encoding behavior", err)
	}
	pipeline.EncodingBehaviorVersion = CurrentEncodingBehaviorVersion
	snapshot.Revision.Config.Dimensions = 0
	if _, err := prepareState(t.Context(), snapshot, &pipeline, DefaultLimits()); !errors.Is(err, ErrInvalidConfig) || errors.Is(err, ErrCorrupt) {
		t.Fatalf("prepareState() error = %v, want invalid candidate configuration", err)
	}
}

func TestSaveChecksStateSizeBeforeStaleGeneration(t *testing.T) {
	t.Parallel()
	root := filepath.Join(t.TempDir(), "store")
	idx := newStoreTestIndex(t)
	_, err := writeFixture(t.Context(), root, idx, fixtureOptions{
		ExpectedCurrentGeneration: &Generation{ID: 1},
		Limits:                    Limits{MaxFileBytes: 64}, // Too small for even empty SSTA, but valid settings.
	})
	if !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("writeFixture() error = %v, want ErrLimitExceeded before ErrStaleGeneration", err)
	}
	if _, err := os.Lstat(root); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("storage root error = %v, want os.ErrNotExist", err)
	}
}

func TestSaveValidatesRevisionBeforeCreatingStorage(t *testing.T) {
	ctx := context.Background()
	idx := newStoreTestIndex(t)
	addTestDocumentSegment(t, ctx, idx, "doc", []float32{1, 2})
	cfg, err := newSettings(Limits{})
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name   string
		mutate func(*indexSnapshot)
		want   error
	}{
		{
			name: "invalid reference metadata",
			mutate: func(candidate *indexSnapshot) {
				candidate.Segments[0].Rows[0].Chunk.ID = ""
			},
			want: ErrInvalidChunkID,
		},
		{
			name: "missing physical index",
			mutate: func(candidate *indexSnapshot) {
				candidate.Segments[0].Index = nil
			},
			want: ErrInvalidSegment,
		},
		{
			name:   "invalid watermark",
			mutate: func(candidate *indexSnapshot) { candidate.Revision.MaxAllocatedVectorID = 0 },
			want:   ErrInternalState,
		},
		{
			name: "duplicate segment",
			mutate: func(candidate *indexSnapshot) {
				candidate.Segments = append(candidate.Segments, candidate.Segments[0])
			},
			want: ErrInvalidSegment,
		},
		{
			name: "rows disagree with vector storage",
			mutate: func(candidate *indexSnapshot) {
				candidate.Segments[0].Rows, candidate.Segments[0].LivenessWords = nil, nil
			},
			want: ErrInvalidSegment,
		},
		{
			name: "malformed liveness",
			mutate: func(candidate *indexSnapshot) {
				candidate.Segments[0].LivenessWords = []uint64{2}
			},
			want: ErrInvalidSegment,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			candidate, err := capture(ctx, idx)
			if err != nil {
				t.Fatal(err)
			}
			tt.mutate(&candidate)
			root := filepath.Join(t.TempDir(), "store")

			if _, err := saveSnapshot(ctx, root, candidate, nil, Generation{}, cfg); !errors.Is(err, tt.want) || errors.Is(err, ErrCorrupt) {
				t.Fatalf("saveSnapshot() error = %v, want %v", err, tt.want)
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
	idx := newStoreTestIndex(t)
	addTestDocumentSegment(t, ctx, idx, "doc", []float32{1, 2})
	indexMetadata, err := capture(ctx, idx)
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name   string
		mutate func(*Config)
		want   error
	}{
		{
			name: "dimensions",
			mutate: func(config *Config) {
				config.Dimensions++
			},
			want: ErrInvalidSegment,
		},
		{
			name: "invalid dimensions",
			mutate: func(config *Config) {
				config.Dimensions = 0
			},
			want: ErrInvalidConfig,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			config := indexMetadata.Revision.Config
			test.mutate(&config)
			if err := validateSegmentCompatibility(indexMetadata.Segments[0].Index, config, len(indexMetadata.Segments[0].Rows)); !errors.Is(err, test.want) {
				t.Fatalf("validateSegmentCompatibility() error = %v, want %v", err, test.want)
			}
		})
	}
}

func decodeTestState(data []byte, limits statecodec.Limits) (storedState, error) {
	return readState(context.Background(), bytes.NewReader(data), binio.FileRef{Size: uint64(len(data)), SHA256: sha256.Sum256(data)}, limits)
}

func readState(ctx context.Context, r io.Reader, ref binio.FileRef, limits statecodec.Limits) (storedState, error) {
	var state storedState
	if err := statecodec.Read(ctx, r, ref, limits, &state); err != nil {
		return storedState{}, err
	}
	return state, nil
}
