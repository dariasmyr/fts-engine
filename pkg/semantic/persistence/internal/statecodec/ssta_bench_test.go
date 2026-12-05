package statecodec

import (
	"fmt"
	"io"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/internal/ordinalset"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
)

func BenchmarkSSTA(b *testing.B) {
	const rows = 25_000
	state, limits := testIndexState(b), testStateLimits()
	state.Config.Operational.Capacity.MaxLiveVectors = rows
	state.Config.Operational.Capacity.MaxStaleVectors = 0
	state.MaxAllocatedVectorID = rows
	limits.MaxVectors, limits.MaxDocuments, limits.MaxFileBytes = rows, rows, 8<<20
	segment := &state.Segments[0]
	segment.Rows = make([]index.VectorRow, rows)
	segment.LivenessWords = ordinalset.Full(rows).SnapshotWords()
	for i := range segment.Rows {
		segment.Rows[i] = index.VectorRow{
			VectorID: index.VectorID(i + 1),
			Chunk:    index.Ref{ID: "chunk", DocID: document.ID(fmt.Sprintf("doc-%06d", i)), Field: "body", EndByte: 5},
		}
	}
	encoded, _, err := EncodeState(state, limits)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("Encode", func(b *testing.B) {
		b.SetBytes(int64(len(encoded)))
		for b.Loop() {
			if _, _, err := EncodeState(state, limits); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("StreamEncode", func(b *testing.B) {
		b.SetBytes(int64(len(encoded)))
		for b.Loop() {
			prepared, err := PrepareState(state, limits)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := prepared.Write(b.Context(), io.Discard); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Decode", func(b *testing.B) {
		b.SetBytes(int64(len(encoded)))
		for b.Loop() {
			if _, err := DecodeState(encoded, limits); err != nil {
				b.Fatal(err)
			}
		}
	})
}
