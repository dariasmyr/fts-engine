package index

import (
	"context"
	"errors"
	"math"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func TestValidateMetadata(t *testing.T) {
	t.Parallel()

	config := newTestIndex(t).Config()
	valid := indexMetadata{
		indexRevision: indexRevision{
			ID:                   IndexID{1},
			Config:               config,
			MaxAllocatedVectorID: 3,
			NextSegmentID:        3,
		},
		Segments: []segmentMetadata{
			{
				ID: 1,
				Rows: []vectorRow{
					metadataTestRow(1, "doc-a", "a-1"),
					metadataTestRow(2, "doc-a", "a-2"),
				},
				LivenessWords: []uint64{0b11},
			},
			{
				ID:            2,
				Rows:          []vectorRow{metadataTestRow(3, "doc-b", "b-1")},
				LivenessWords: []uint64{0b1},
			},
		},
	}

	tests := []struct {
		name    string
		mutate  func(*indexMetadata)
		wantErr error
	}{
		{
			name: "zero vector ID",
			mutate: func(metadata *indexMetadata) {
				metadata.Segments[0].Rows[0].VectorID = 0
			},
			wantErr: ErrInvalidSegment,
		},
		{
			name: "unordered vector IDs within segment",
			mutate: func(metadata *indexMetadata) {
				metadata.Segments[0].Rows[1].VectorID = 1
			},
			wantErr: ErrInvalidSegment,
		},
		{
			name: "duplicate segment ID",
			mutate: func(metadata *indexMetadata) {
				metadata.Segments[1].ID = metadata.Segments[0].ID
			},
			wantErr: ErrInvalidSegment,
		},
		{
			name: "global vector order",
			mutate: func(metadata *indexMetadata) {
				metadata.Segments[1].Rows[0].VectorID = 2
			},
			wantErr: ErrInvalidSegment,
		},
		{
			name: "allocated watermark",
			mutate: func(metadata *indexMetadata) {
				metadata.MaxAllocatedVectorID = 2
			},
			wantErr: ErrInternalState,
		},
		{
			name: "next segment watermark",
			mutate: func(metadata *indexMetadata) {
				metadata.NextSegmentID = 2
			},
			wantErr: ErrInternalState,
		},
		{
			name: "configured segment count",
			mutate: func(metadata *indexMetadata) {
				metadata.Config.Operational.Capacity.MaxSegments = 1
			},
			wantErr: ErrCapacityExceeded,
		},
		{
			name: "live vector count",
			mutate: func(metadata *indexMetadata) {
				setValidationRows(metadata, config.Operational.Capacity.MaxLiveVectors+1, true)
			},
			wantErr: ErrCapacityExceeded,
		},
		{
			name: "stale vector count",
			mutate: func(metadata *indexMetadata) {
				setValidationRows(metadata, config.Operational.Capacity.MaxStaleVectors+1, false)
			},
			wantErr: ErrCapacityExceeded,
		},
		{
			name: "duplicate physical chunk",
			mutate: func(metadata *indexMetadata) {
				metadata.Segments[0].Rows[1].Chunk = metadata.Segments[0].Rows[0].Chunk
			},
			wantErr: ErrInvalidSegment,
		},
		{
			name: "live document spans segments",
			mutate: func(metadata *indexMetadata) {
				metadata.Segments[1].Rows[0].Chunk.DocID = "doc-a"
			},
			wantErr: ErrInvalidSegment,
		},
		{
			name: "non-contiguous live document vector IDs",
			mutate: func(metadata *indexMetadata) {
				metadata.Segments[0].Rows[1].VectorID = 3
				metadata.Segments[1].Rows[0].VectorID = 4
				metadata.MaxAllocatedVectorID = 4
			},
			wantErr: ErrInvalidSegment,
		},
		{
			name: "chunks per live document",
			mutate: func(metadata *indexMetadata) {
				metadata.Config.Operational.Ingestion.MaxChunksPerDocument = 2
				metadata.Segments[0].Rows = append(metadata.Segments[0].Rows, metadataTestRow(3, "doc-a", "a-3"))
				metadata.Segments[0].LivenessWords[0] = 0b111
				metadata.Segments[1].Rows[0].VectorID = 4
				metadata.MaxAllocatedVectorID = 4
			},
			wantErr: ErrInvalidSegment,
		},
		{
			name: "invalid metadata range",
			mutate: func(metadata *indexMetadata) {
				metadata.Segments[0].Rows[0].Chunk.StartByte = 2
			},
			wantErr: ErrInvalidSegment,
		},
		{
			name: "invalid UTF-8 document ID",
			mutate: func(metadata *indexMetadata) {
				metadata.Segments[0].Rows[0].Chunk.DocID = document.ID("\xff")
			},
			wantErr: ErrInvalidSegment,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			metadata := cloneGenerationState(valid)
			test.mutate(&metadata)
			if err := validateMetadata(context.Background(), metadata); !errors.Is(err, test.wantErr) {
				t.Fatalf("validateMetadata() error = %v, want %v", err, test.wantErr)
			}
		})
	}

	if err := validateMetadata(context.Background(), valid); err != nil {
		t.Fatalf("valid metadata error = %v", err)
	}
	empty := indexMetadata{indexRevision: indexRevision{ID: IndexID{1}, Config: config, NextSegmentID: 1}}
	if err := validateMetadata(context.Background(), empty); err != nil {
		t.Fatalf("empty metadata error = %v", err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := validateMetadata(canceled, valid); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled validation error = %v, want context.Canceled", err)
	}
	if err := validateMetadata(nil, valid); !errors.Is(err, vector.ErrNilContext) {
		t.Fatalf("nil context error = %v, want vector.ErrNilContext", err)
	}
}

func TestValidateMetadataOrdinalBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name  string
		count int
		words []uint64
		want  error
	}{
		{"63 rows", 63, []uint64{1 << 62}, nil},
		{"64 rows", 64, []uint64{1 << 63}, nil},
		{"65 rows", 65, []uint64{0, 1}, nil},
		{"short words", 65, []uint64{1}, ErrInvalidSegment},
		{"long words", 64, []uint64{1, 0}, ErrInvalidSegment},
		{"tail bits", 65, []uint64{0, 2}, ErrInvalidSegment},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := newTestIndex(t).Config()
			config.Operational.Capacity.MaxStaleVectors = 65
			rows := make([]vectorRow, tc.count)
			for i := range rows {
				id := VectorID(math.MaxUint64) - VectorID(tc.count-i-1)
				rows[i] = metadataTestRow(id, "doc", ChunkID(string(rune('ა'+i))))
			}
			metadata := indexMetadata{
				indexRevision: indexRevision{ID: IndexID{1}, Config: config, MaxAllocatedVectorID: math.MaxUint64, NextSegmentID: math.MaxUint64},
				Segments:      []segmentMetadata{{ID: math.MaxUint64 - 1, Rows: rows, LivenessWords: tc.words}},
			}
			if err := validateMetadata(t.Context(), metadata); !errors.Is(err, tc.want) {
				t.Fatalf("validateMetadata() = %v, want %v", err, tc.want)
			}
		})
	}
}

func metadataTestRow(vectorID VectorID, documentID document.ID, chunkID ChunkID) vectorRow {
	return vectorRow{
		VectorID: vectorID,
		Chunk: Ref{
			ID: chunkID, DocID: documentID, Field: document.DefaultField, EndByte: 1,
		},
	}
}

func cloneGenerationState(metadata indexMetadata) indexMetadata {
	metadata.Segments = append([]segmentMetadata(nil), metadata.Segments...)
	for i := range metadata.Segments {
		metadata.Segments[i].Rows = append([]vectorRow(nil), metadata.Segments[i].Rows...)
		metadata.Segments[i].LivenessWords = append([]uint64(nil), metadata.Segments[i].LivenessWords...)
	}
	return metadata
}

func setValidationRows(metadata *indexMetadata, count int, live bool) {
	rows := make([]vectorRow, count)
	for i := range rows {
		rows[i] = metadataTestRow(
			VectorID(i+1),
			document.ID("doc-"+string(rune('a'+i))),
			ChunkID("chunk-"+string(rune('a'+i))),
		)
	}
	word := uint64(0)
	if live {
		word = uint64(1)<<uint(count) - 1
	}
	metadata.Segments = []segmentMetadata{{ID: 1, Rows: rows, LivenessWords: []uint64{word}}}
	metadata.MaxAllocatedVectorID = VectorID(count)
	metadata.NextSegmentID = 2
}
