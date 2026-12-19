package statecodec

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash/crc32"
	"io"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/internal/binio/record"
	"github.com/dariasmyr/fts-engine/v2/pkg/chunk"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/encoding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

func TestStateWireCompatibility(t *testing.T) {
	// Captured before moving the model contract out of service (22b065a).
	const header = "53535441120000000102030405060708090a0b0c0d0e0f10020000000100000008000000070000000300000002000000" +
		"020000000800000001000000030000000400000008000000040000000800000008000000080000006300000000000000"
	const pipeline = "010000000200000010000000080000001000000002000000050000000100000000080000000000001800000000000000" +
		"050000006d6f64656c0200000076310a000000646f63756d656e743a200700000071756572793a20"
	const rows = "0b000000000000000200000000000000020000000000000001000000010000000000000002000000010000000300000000000000" +
		"0100000000000000070000006368756e6b2d3105000000646f632d31050000007469746c650000000000000000000000000500000000000000" +
		"0200000000000000070000006368756e6b2d3205000000646f632d3104000000626f64790100000006000000000000000c00000000000000"
	for _, tc := range []struct {
		name string
		wire string
	}{
		{"raw", header + "00000000" + rows + "5a82f6e8"},
		{"model", header + pipeline + rows + "3a203b19"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := testIndexState(t)
			if tc.name == "raw" {
				want.Pipeline = nil
			}
			wire, err := hex.DecodeString(tc.wire)
			if err != nil {
				t.Fatal(err)
			}
			data, _, err := EncodeState(want, testStateLimits())
			if err != nil || !bytes.Equal(data, wire) {
				t.Fatalf("unexpected SSTA bytes: %x, err: %v", data, err)
			}
			got, err := DecodeState(wire, testStateLimits())
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("decoded state: %+v, err: %v", got, err)
			}
		})
	}
}

func TestWriteStateFailsAfterWritingFirstBlock(t *testing.T) {
	t.Parallel()
	value, limits := testIndexState(t), testStateLimits()
	value.Segments[0].Rows[0].Chunk.Field = strings.Repeat("é", 42<<10)
	limits.MaxStringBytes = 96 << 10
	state, err := PrepareState(value, limits)
	if err != nil {
		t.Fatal(err)
	}
	want := errors.New("write failed")
	for _, tt := range []struct {
		name  string
		write func([]byte) (int, error)
		err   error
	}{
		{"write error", func(p []byte) (int, error) { return len(p) / 2, want }, want},
		{"short write", func(p []byte) (int, error) { return len(p) / 2, nil }, io.ErrShortWrite},
		{"no progress", func([]byte) (int, error) { return 0, nil }, io.ErrShortWrite},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var calls int
			writer := stateWriterFunc(func(p []byte) (int, error) {
				calls++
				if calls == 1 {
					return len(p), nil
				}
				return tt.write(p)
			})
			ref, err := state.Write(t.Context(), writer)
			if !errors.Is(err, tt.err) || ref != (binio.FileRef{}) || calls != 2 {
				t.Fatalf("Write = %+v, %v, %d calls; want zero ref, %v, 2 calls", ref, err, calls, tt.err)
			}
		})
	}
}

type stateWriterFunc func([]byte) (int, error)

func (write stateWriterFunc) Write(p []byte) (int, error) { return write(p) }

func TestReadStateShortReadsAndIntegrityPriority(t *testing.T) {
	t.Parallel()
	limits := testStateLimits()
	state := testIndexState(t)
	valid, ref, err := EncodeState(state, limits)
	if err != nil {
		t.Fatal(err)
	}
	read := func(data []byte, ref binio.FileRef) (State, error) {
		return ReadState(t.Context(), iotest.OneByteReader(bytes.NewReader(data)), ref, limits)
	}
	if got, err := read(valid, ref); err != nil || !reflect.DeepEqual(got, state) {
		t.Fatalf("short reads failed: %+v, %v", got, err)
	}
	broken := slices.Clone(valid)
	broken[len(broken)-1] ^= 1
	if _, err := read(broken, ref); !errors.Is(err, record.ErrCorrupt) {
		t.Fatalf("bad CRC and SHA: %v", err)
	}
	binary.LittleEndian.PutUint16(broken[4:6], 0xffff)
	if _, err := read(broken, ref); !errors.Is(err, record.ErrCorrupt) {
		t.Fatalf("SHA should take priority over version and CRC: %v", err)
	}
	matching := binio.FileRef{Size: ref.Size, SHA256: sha256.Sum256(broken)}
	if _, err := read(broken, matching); !errors.Is(err, record.ErrUnsupportedVersion) {
		t.Fatalf("version should take priority over CRC: %v", err)
	}
	for _, bad := range [][]byte{valid[:len(valid)-1], append(slices.Clone(valid), 0)} {
		if _, err := read(bad, ref); !errors.Is(err, record.ErrCorrupt) {
			t.Fatalf("wrong stream length: %v", err)
		}
	}
}

func TestReadStateStringSpansBlocks(t *testing.T) {
	t.Parallel()
	limits := testStateLimits()
	limits.MaxStringBytes = 128 << 10
	state := testIndexState(t)
	state.Segments[0].Rows[0].Chunk.ID = index.ChunkID(strings.Repeat("é", 42<<10))
	data, ref, err := EncodeState(state, limits)
	if err != nil {
		t.Fatal(err)
	}
	got, err := ReadState(t.Context(), bytes.NewReader(data), ref, limits)
	if err != nil || !reflect.DeepEqual(got, state) {
		t.Fatalf("long string did not round trip: %v", err)
	}
}

func TestDecodeStateClassifiesCounts(t *testing.T) {
	value := testIndexState(t)
	value.Pipeline = nil
	limits := testStateLimits()
	data, _, err := EncodeState(value, limits)
	if err != nil {
		t.Fatal(err)
	}
	// With no pipeline, the first segment starts immediately after the fixed header.
	segmentStart := stateFixedEncodedSize - record.ChecksumSize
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
			if _, err := DecodeState(mutated, limits); !errors.Is(err, tc.want) {
				t.Fatalf("DecodeState() error = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestStateMetricWireID(t *testing.T) {
	limits := testStateLimits()
	data, _, err := EncodeState(testIndexState(t), limits)
	if err != nil {
		t.Fatal(err)
	}
	const offset = record.HeaderSize + stateIndexIDSize + record.Uint32Size
	if data[offset] != 1 {
		t.Fatalf("encoded metric = %d, want cosine wire ID 1", data[offset])
	}
	for _, invalid := range []byte{0, 255} {
		data[offset] = invalid
		body := data[:len(data)-record.ChecksumSize]
		binary.LittleEndian.PutUint32(data[len(body):], crc32.ChecksumIEEE(body))
		if _, err := DecodeState(data, limits); !errors.Is(err, record.ErrCorrupt) {
			t.Fatalf("metric %d: DecodeState() error = %v, want ErrCorrupt", invalid, err)
		}
	}
}

func TestStateVersionAndLifecycleLimitsRoundTrip(t *testing.T) {
	value := testIndexState(t)
	limits := testStateLimits()
	data, _, err := EncodeState(value, limits)
	if err != nil {
		t.Fatal(err)
	}
	if version := binary.LittleEndian.Uint16(data[4:6]); version != 18 {
		t.Fatalf("state version = %d, want 18", version)
	}
	decoded, err := DecodeState(data, limits)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Config.Operational.Capacity.MaxStaleVectors != 7 || decoded.Config.Operational.Capacity.MaxSegments != 3 {
		t.Fatalf("decoded lifecycle limits = %+v", decoded.Config.Operational.Capacity)
	}
	if decoded.ID != value.ID {
		t.Fatalf("decoded index ID = %x, want %x", decoded.ID, value.ID)
	}

	binary.LittleEndian.PutUint16(data[4:6], 17)
	if _, err := DecodeState(data, limits); !errors.Is(err, record.ErrUnsupportedVersion) {
		t.Fatalf("DecodeState old version error = %v, want record.ErrUnsupportedVersion", err)
	}
}

func TestStateChecksWireShapeAndPhysicalBudgets(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*State, *Config)
		want   error
	}{
		{name: "trailing liveness bits", mutate: func(state *State, _ *Config) {
			state.Segments[0].LivenessWords[0] |= 4
		}, want: record.ErrCorrupt},
		{name: "invalid UTF-8", mutate: func(state *State, _ *Config) {
			state.Segments[0].Rows[0].Chunk.Field = "\xff"
		}, want: record.ErrLimitExceeded},
		{name: "stale chunks count toward the physical budget", mutate: func(state *State, limits *Config) {
			state.Config.Operational.Ingestion.MaxChunksPerDocument = 1
			state.Segments[0].LivenessWords[0] = 1
			limits.MaxChunksPerDocument = 1
		}, want: record.ErrLimitExceeded},
		{name: "stale documents count toward the physical budget", mutate: func(state *State, limits *Config) {
			state.Segments[0].Rows[1].Chunk.DocID = "stale-doc"
			state.Segments[0].LivenessWords[0] = 1
			limits.MaxDocuments = 1
		}, want: record.ErrLimitExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state, limits := testIndexState(t), testStateLimits()
			tc.mutate(&state, &limits)
			if _, _, err := EncodeState(state, limits); !errors.Is(err, tc.want) {
				t.Fatalf("EncodeState() = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestStateRoundTrip(t *testing.T) {
	value := testIndexState(t)
	data, _, err := EncodeState(value, testStateLimits())
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeState(data, testStateLimits())
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(decoded, value) {
		t.Fatalf("decoded state = %+v, want %+v", decoded, value)
	}
}

func TestStateWireLayoutIsReproducible(t *testing.T) {
	value := testIndexState(t)
	first, _, err := EncodeState(value, testStateLimits())
	if err != nil {
		t.Fatal(err)
	}
	second, _, err := EncodeState(value, testStateLimits())
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(first, second) {
		t.Fatal("EncodeState produced different bytes for the same value")
	}
	const wantSize = 353
	const wantHash = "7007eceb9b04d7999f63a527ec180e6b6d92e156ebe2fe0c835534bf0521de26"
	if got := len(first); got != wantSize {
		t.Fatalf("encoded size = %d, want %d", got, wantSize)
	}
	if got := hashString(first); got != wantHash {
		t.Fatalf("encoded SHA-256 = %s, want %s", got, wantHash)
	}
}

func TestStatePreservesEncodingBehaviorVersion(t *testing.T) {
	value := testIndexState(t)
	value.Pipeline.EncodingBehaviorVersion = 42
	data, _, err := EncodeState(value, testStateLimits())
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeState(data, testStateLimits())
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Pipeline == nil || decoded.Pipeline.EncodingBehaviorVersion != 42 {
		t.Fatalf("encoding behavior version = %+v, want 42", decoded.Pipeline)
	}
}

func TestStateGenerationConfigLimitsValidation(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*State)
	}{
		{
			name: "physical vectors",
			mutate: func(value *State) {
				value.Config.Operational.Capacity.MaxLiveVectors = 100
				value.Config.Operational.Capacity.MaxStaleVectors = 100
			},
		},
		{
			name: "segments",
			mutate: func(value *State) {
				value.Config.Operational.Capacity.MaxSegments = 17
			},
		},
		{
			name: "dimensions",
			mutate: func(value *State) {
				value.Config.Dimensions = 129
			},
		},
		{
			name: "query chunks",
			mutate: func(value *State) {
				value.Config.Operational.Search.MaxQueryChunks = 17
			},
		},
		{
			name: "search results",
			mutate: func(value *State) {
				value.Config.Operational.Search.MaxResults = 129
			},
		},
		{
			name: "ef search",
			mutate: func(value *State) {
				value.Config.Operational.Search.MaxEfSearch = 129
			},
		},
		{
			name: "visit limit",
			mutate: func(value *State) {
				value.Config.Operational.Search.MaxVisitLimit = 129
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			value := testIndexState(t)
			tt.mutate(&value)
			if _, _, err := EncodeState(value, testStateLimits()); !errors.Is(err, record.ErrLimitExceeded) {
				t.Fatalf("EncodeState error = %v, want record.ErrLimitExceeded", err)
			}
		})
	}
}

func TestDecodeStateRejectsSegmentLimit(t *testing.T) {
	t.Parallel()

	value := testIndexState(t)
	value.Segments = []index.SegmentMetadata{{ID: 1}, {ID: 2}}
	data, _, err := EncodeState(value, testStateLimits())
	if err != nil {
		t.Fatal(err)
	}
	limits := testStateLimits()
	limits.MaxSegments = 1
	if _, err := DecodeState(data, limits); !errors.Is(err, record.ErrLimitExceeded) {
		t.Fatalf("DecodeState() error = %v, want record.ErrLimitExceeded", err)
	}
}

func testIndexState(tb testing.TB) State {
	tb.Helper()
	return State{
		Pipeline: &encoding.PipelineContract{
			Model: embedding.Model{
				ID: "model", Revision: "v1", Dimensions: 2, ContextTokens: 16,
				DocumentPrefix: "document: ", QueryPrefix: "query: ",
			},
			Chunking:                chunk.Config{TargetBytes: 8, MaxBytes: 16, OverlapBytes: 2},
			Limits:                  encoding.EncodingLimits{MaxFields: 5, MaxSourceBytes: 2048, MaxEmbeddingBytes: 24},
			EncodingBehaviorVersion: 1,
		},
		IndexMetadata: index.IndexMetadata{
			Revision: index.Revision{
				ID: index.IndexID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
				Config: index.Config{
					Dimensions: 2,

					Build: hnsw.BuildConfig{MaxNeighbors: 4, EfConstruction: 8, Seed: 99},
					Operational: index.OperationalLimits{
						Capacity:       index.CapacityLimits{MaxLiveVectors: 8, MaxStaleVectors: 7, MaxSegments: 3},
						Ingestion:      index.IngestionLimits{MaxChunksPerDocument: 2},
						Search:         index.SearchLimits{MaxResults: 2, MaxCandidateChunks: 8, MaxChunksPerResult: 1, MaxQueryChunks: 3, MaxEfSearch: 8, MaxVisitLimit: 8},
						SearchDefaults: hnsw.SearchConfig{EfSearch: 4, VisitLimit: 8},
					},
				},
				IndexVersion:         11,
				MaxAllocatedVectorID: 2,
				NextSegmentID:        2,
			},
			Segments: []index.SegmentMetadata{{
				ID: 1,
				Rows: []index.VectorRow{
					{VectorID: 1, Chunk: index.Ref{ID: "chunk-1", DocID: document.ID("doc-1"), Field: "title", Ordinal: 0, StartByte: 0, EndByte: 5}},
					{VectorID: 2, Chunk: index.Ref{ID: "chunk-2", DocID: document.ID("doc-1"), Field: "body", Ordinal: 1, StartByte: 6, EndByte: 12}},
				},
				LivenessWords: []uint64{3},
			}},
		},
	}
}

func testStateLimits() Config {
	return Config{
		Limits:               record.Limits{MaxFileBytes: 1 << 20, MaxStringBytes: 1024},
		MaxVectorBytes:       1 << 20,
		MaxDimensions:        128,
		MaxVectors:           128,
		MaxSegments:          16,
		MaxDocuments:         128,
		MaxChunksPerDocument: 16,
		MaxQueryChunks:       16,
		MaxK:                 128,
		MaxEfSearch:          128,
		MaxVisitLimit:        128,
	}
}

func hashString(data []byte) string {
	const hex = "0123456789abcdef"
	sum := sha256.Sum256(data)
	result := make([]byte, len(sum)*2)
	for i, value := range sum {
		result[2*i] = hex[value>>4]
		result[2*i+1] = hex[value&0x0f]
	}
	return string(result)
}
