package index

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

const topK = 20

var corpusRoot = flag.String("corpus-root", "", "directory containing sample-25k and sample-255k")

type researchCase struct {
	Rows                    int
	Mode, GraphSHA256       string
	Level0Links, UpperLinks int
	Search                  []searchReference
}

type searchReference struct {
	Ef           int
	Recall20     float64
	ResultSHA256 string
}

func TestResearch(t *testing.T) {
	root := *corpusRoot
	if root == "" {
		t.Skip("pass -corpus-root to run the corpus tests")
	}
	data, err := os.ReadFile("../../../benchmarks/scalar-baseline/testdata/expected-results.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []researchCase
	if err := json.Unmarshal(data, &cases); err != nil {
		t.Fatal(err)
	}
	data, err = os.ReadFile("../../../benchmarks/scalar-baseline/testdata/query-embeddings.f32le")
	if err != nil {
		t.Fatal(err)
	}
	var queries [256][768]float32
	if len(data) != binary.Size(queries) || fmt.Sprintf("%x", sha256.Sum256(data)) != "4bd5bcb8534bb80d4fcf37ba25f2d292b384c97856c1a31f34973e6c423050e9" {
		t.Fatal("expected 256 frozen vectors of dimension 768")
	}
	if err := binary.Read(bytes.NewReader(data), binary.LittleEndian, &queries); err != nil {
		t.Fatal(err)
	}
	for _, corpus := range []struct {
		name, currentHash string
		rows              int
	}{
		{"sample-25k", "16a81612dfefff721e28800ac8d3bc945baa60bd194165fe0db708accb67387f", 25000},
		{"sample-255k", "e0bc992e6e7ebcc3d4f848af49e39b11ef313d1773ce012a526d289406aa7759", 244014},
	} {
		t.Run(corpus.name, func(t *testing.T) {
			dir := filepath.Join(root, corpus.name)
			current, err := os.ReadFile(filepath.Join(dir, "CURRENT"))
			if err != nil {
				t.Fatal(err)
			}
			if got := fmt.Sprintf("%x", sha256.Sum256(current)); got != corpus.currentHash {
				t.Fatalf("unexpected CURRENT: %s", got)
			}
			loaded, err := Open(t.Context(), dir, OpenOptions{Limits: Limits{MaxFileBytes: 1 << 30, MaxLoadBytes: 8 << 30}})
			if err != nil {
				t.Fatal(err)
			}
			snap, err := capture(t.Context(), loaded.Index())
			if err != nil {
				t.Fatal(err)
			}
			if len(snap.Segments) != 1 || len(snap.Segments[0].Rows) != corpus.rows {
				t.Fatalf("expected one segment of %d rows", corpus.rows)
			}
			seg := snap.Segments[0]
			exact := seg.Index.Vectors().(*vector.Float32Matrix)
			truth := exhaustive(t, exact, seg.Rows, queries[:])
			for _, mode := range []string{"f32", "per-invNorm-x4"} {
				n := slices.IndexFunc(cases, func(tc researchCase) bool { return tc.Rows == corpus.rows && tc.Mode == mode })
				if n < 0 || len(cases[n].Search) == 0 {
					t.Fatalf("missing research reference for %s", mode)
				}
				tc := cases[n]
				t.Run(tc.Mode, func(t *testing.T) {
					checkBuild(t, snap, tc, queries[:], truth, false, dir)
				})
				if tc.Mode == "per-invNorm-x4" {
					t.Run("stream-int8", func(t *testing.T) { checkBuild(t, snap, tc, queries[:], truth, true, dir) })
				}
			}
		})
	}
}

func checkBuild(t *testing.T, snap indexSnapshot, tc researchCase, queries [][768]float32, truth [][]string, stream bool, dir string) {
	cfg := snap.Revision.Config
	cfg.Build = hnsw.BuildConfig{MaxNeighbors: 16, EfConstruction: 128, Seed: 0}
	seg := snap.Segments[0]
	exact := seg.Index.Vectors().(*vector.Float32Matrix)
	var matrix vector.Matrix = exact
	if tc.Mode == "per-invNorm-x4" {
		cfg.Representation = vector.Int8
		if stream {
			matrix = readStreaming(t, dir, tc.Rows)
		} else {
			var err error
			matrix, err = vector.NewInt8MatrixFromVectors(exact.Spec(), exact.Len(), func(yield func(vector.Vector, error) bool) {
				for i := range exact.Len() {
					if !yield(exact.Row(vector.Ordinal(i))) {
						return
					}
				}
			})
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	start := time.Now()
	graph, err := hnsw.Build(t.Context(), matrix, hnsw.Config{Build: cfg.Build, Search: cfg.Operational.SearchDefaults})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("build %s", time.Since(start))
	stats := graph.Stats()
	if int(stats.Level0LinkCount) != tc.Level0Links || int(stats.UpperLinkCount) != tc.UpperLinks {
		t.Errorf("links %d/%d, want %d/%d", stats.Level0LinkCount, stats.UpperLinkCount, tc.Level0Links, tc.UpperLinks)
	}
	meta, err := graph.WriteGraph(t.Context(), io.Discard, hnsw.FileRef{Size: 1, SHA256: sha256.Sum256([]byte("compact-build"))})
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprintf("%x", meta.SHA256); tc.GraphSHA256 != "" && got != tc.GraphSHA256 {
		t.Errorf("graph SHA256 %s, want %s", got, tc.GraphSHA256)
	}
	candidate := snap
	candidate.Revision.Config = cfg
	candidate.Segments = []segmentSnapshot{seg}
	candidate.Segments[0].Index = graph
	idx, err := restore(t.Context(), candidate)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range tc.Search {
		checkSearch(t, idx, queries, truth, want)
	}
}

func checkSearch(t *testing.T, idx Index, queries [][768]float32, truth [][]string, want searchReference) {
	hash := sha256.New()
	encoder := json.NewEncoder(hash)
	matches := 0
	var times []time.Duration
	for pass := -1; pass < 3; pass++ {
		for i := range queries {
			start := time.Now()
			res, err := idx.Search(t.Context(), [][]float32{queries[i][:]}, topK, QueryConfig{EfSearch: want.Ef})
			elapsed := time.Since(start)
			if err != nil {
				t.Fatal(err)
			}
			if pass >= 0 {
				times = append(times, elapsed)
			}
			if pass != 0 {
				continue
			}
			// The frozen single-chunk corpus hashes the original JSON result shape.
			type baselineHit struct {
				DocID    string
				Distance float64
				Chunks   []chunkHit
			}
			baseline := make([]baselineHit, len(res.Hits))
			for j, hit := range res.Hits {
				baseline[j] = baselineHit{
					DocID: string(hit.BestChunk.DocID), Distance: hit.BestChunkDistance,
					Chunks: []chunkHit{{Ref: hit.BestChunk, Distance: hit.BestChunkDistance}},
				}
			}
			if err := encoder.Encode(baseline); err != nil {
				t.Fatal(err)
			}
			for _, hit := range res.Hits {
				if slices.Contains(truth[i], string(hit.BestChunk.DocID)) {
					matches++
				}
			}
		}
	}
	slices.Sort(times)
	recall := float64(matches) / float64(topK*len(queries))
	got := fmt.Sprintf("%x", hash.Sum(nil))
	t.Logf("ef=%d recall@20=%.8f p50=%s p95=%s p99=%s", want.Ef, recall, times[(len(times)*50-1)/100], times[(len(times)*95-1)/100], times[(len(times)*99-1)/100])
	if recall != want.Recall20 || (want.ResultSHA256 != "" && got != want.ResultSHA256) {
		t.Errorf("ef=%d recall=%v SHA256=%s, want %v %s", want.Ef, recall, got, want.Recall20, want.ResultSHA256)
	}
}

func readStreaming(t testing.TB, dir string, count int) *vector.Int8Matrix {
	t.Helper()
	loaded := loadInt8(t, dir)
	snap, err := capture(t.Context(), loaded.Index())
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Segments) != 1 {
		t.Fatal("expected one compacted segment")
	}
	m, ok := snap.Segments[0].Index.Vectors().(*vector.Int8Matrix)
	if !ok || m.Len() != count {
		t.Fatal("unexpected loaded matrix")
	}
	return m
}

func loadInt8(t testing.TB, dir string) Store {
	t.Helper()
	loaded, err := Open(t.Context(), dir, OpenOptions{Representation: vector.Int8, Limits: Limits{MaxFileBytes: 1 << 30, MaxLoadBytes: 8 << 30}})
	if err != nil {
		t.Fatal(err)
	}
	return loaded
}

func BenchmarkLoadInt8(b *testing.B) {
	root := *corpusRoot
	if root == "" {
		b.Skip("pass -corpus-root to benchmark loading the full corpus")
	}
	dir := filepath.Join(root, "sample-255k")
	b.ReportAllocs()
	b.SetBytes(244014 * 768 * 4)
	for b.Loop() {
		loadInt8(b, dir)
	}
}

func exhaustive(t *testing.T, m *vector.Float32Matrix, rows []vectorRow, queries [][768]float32) [][]string {
	t.Helper()
	type neighbor struct {
		distance   float64
		doc, chunk string
	}
	compare := func(a, b neighbor) int {
		return cmp.Or(cmp.Compare(a.distance, b.distance), cmp.Compare(a.chunk, b.chunk), cmp.Compare(a.doc, b.doc))
	}
	truth := make([][]string, len(queries))
	for i := range queries {
		v, err := m.Spec().Prepare(queries[i][:])
		if err != nil {
			t.Fatal(err)
		}
		q := vector.NewQuery(v)
		top := make([]neighbor, 0, topK+1)
		for n, row := range rows {
			d, err := m.DistanceQuery(&q, [4]vector.Ordinal{vector.Ordinal(n)}, 1)
			if err != nil {
				t.Fatal(err)
			}
			if len(top) == topK && d[0] > top[topK-1].distance {
				continue
			}
			h := neighbor{d[0], string(row.Chunk.DocID), string(row.Chunk.ID)}
			pos, _ := slices.BinarySearchFunc(top, h, compare)
			top = slices.Insert(top, pos, h)
			top = top[:min(topK, len(top))]
		}
		for _, h := range top {
			truth[i] = append(truth[i], h.doc)
		}
	}
	return truth
}
