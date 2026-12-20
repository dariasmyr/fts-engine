package statecodec

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"slices"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/internal/binio/record"
)

type rawSource struct{}

func (rawSource) Header() Header {
	cfg := Config{Dimensions: 2, MaxChunksPerDocument: 2, MaxLiveVectors: 2, MaxEfSearch: 2}
	return Header{Config: cfg, SegmentCount: 1}
}
func (rawSource) Segment(int) Segment { return Segment{ID: 1, RowCount: 2, LivenessWords: []uint64{3}} }
func (rawSource) Row(_, i int) Row {
	return Row{VectorID: uint64(i + 1), DocID: "doc", ChunkID: "chunk", Field: "body", Ordinal: uint32(i)}
}

// These malformed records must fail before asking the index to allocate rows.
type rejectSegments struct {
	rawSource
	t *testing.T
}

func (dst rejectSegments) Init(h Header) {
	if h.SegmentCount != 1 {
		dst.t.Fatalf("accepted invalid segment count %d", h.SegmentCount)
	}
}
func (dst rejectSegments) InitSegment(_ int, s Segment) {
	dst.t.Fatalf("requested allocation for invalid segment: %+v", s)
}
func (dst rejectSegments) SetRow(_, _ int, _ Row) { dst.t.Fatal("unexpected row") }

func rawRecord(t *testing.T) ([]byte, Limits) {
	t.Helper()
	limits := Limits{
		Limits:         record.Limits{MaxFileBytes: 1 << 20, MaxStringBytes: 1024},
		MaxVectorBytes: 1 << 20, MaxDimensions: 128, MaxVectors: 128, MaxSegments: 16,
		MaxDocuments: 128, MaxChunksPerDocument: 16, MaxQueryChunks: 16, MaxEfSearch: 128, MaxVisitLimit: 128,
	}
	state, err := Prepare(rawSource{}, limits)
	if err != nil {
		t.Fatal(err)
	}
	var data bytes.Buffer
	if _, err := state.Write(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	return data.Bytes(), limits
}

func TestDecodeStateClassifiesCounts(t *testing.T) {
	data, limits := rawRecord(t)
	// With no pipeline, the first segment starts immediately after the fixed header.
	segmentStart := fixedEncodedSize - record.ChecksumSize
	segmentCount := segmentStart - record.Uint32Size
	rowCount := segmentStart + record.Uint64Size
	wordCount := rowCount + record.Uint32Size
	for _, tc := range []struct {
		name   string
		offset int
		count  uint32
		want   error
	}{
		{name: "segment count exceeds payload", offset: segmentCount, count: uint32(limits.MaxSegments), want: record.ErrCorrupt},
		{name: "row count exceeds payload", offset: rowCount, count: 8, want: record.ErrCorrupt},
		{name: "invalid liveness count", offset: wordCount, count: 0, want: record.ErrCorrupt},
		{name: "segment count exceeds budget", offset: segmentCount, count: uint32(limits.MaxSegments) + 1, want: record.ErrLimitExceeded},
		{name: "row count exceeds budget", offset: rowCount, count: uint32(limits.MaxVectors) + 1, want: record.ErrLimitExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mutated := slices.Clone(data)
			binary.LittleEndian.PutUint32(mutated[tc.offset:], tc.count)
			body := mutated[:len(mutated)-record.ChecksumSize]
			binary.LittleEndian.PutUint32(mutated[len(body):], crc32.ChecksumIEEE(body))
			if err := Decode(mutated, limits, rejectSegments{t: t}); !errors.Is(err, tc.want) {
				t.Fatalf("decodeState() error = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestStateMetricWireID(t *testing.T) {
	data, limits := rawRecord(t)
	const offset = record.HeaderSize + indexIDSize + record.Uint32Size
	if data[offset] != 1 {
		t.Fatalf("encoded metric = %d, want cosine wire ID 1", data[offset])
	}
	for _, invalid := range []byte{0, 255} {
		data[offset] = invalid
		body := data[:len(data)-record.ChecksumSize]
		binary.LittleEndian.PutUint32(data[len(body):], crc32.ChecksumIEEE(body))
		if err := Decode(data, limits, rejectSegments{t: t}); !errors.Is(err, record.ErrCorrupt) {
			t.Fatalf("metric %d: decodeState() error = %v, want ErrCorrupt", invalid, err)
		}
	}
}
