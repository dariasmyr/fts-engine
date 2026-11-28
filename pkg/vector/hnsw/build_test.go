package hnsw

import (
	"context"
	"crypto/sha256"
	"fmt"
	"math"
	"reflect"
	"runtime"
	"slices"
	"sync"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func TestBuildProducesDeterministicValidTopology(t *testing.T) {
	t.Parallel()

	values := make([][]float32, 32)
	for i := range values {
		values[i] = []float32{float32(i % 8), float32(i / 8)}
	}
	spec, err := vector.NewSpec(2, vector.MetricL2Squared)
	if err != nil {
		t.Fatal(err)
	}
	store, err := vector.NewMatrix(spec.Dimensions(), spec.Metric(), values)
	if err != nil {
		t.Fatal(err)
	}
	config := Config{
		Build:  BuildConfig{MaxNeighbors: 4, EfConstruction: 32, Seed: 7},
		Search: SearchConfig{EfSearch: 16, VisitLimit: len(values)},
	}

	first, err := Build(context.Background(), store, config)
	if err != nil {
		t.Fatal(err)
	}
	second, err := Build(context.Background(), store, config)
	if err != nil {
		t.Fatal(err)
	}
	firstTopology := dumpTopology(first.Topology())
	if secondTopology := dumpTopology(second.Topology()); !reflect.DeepEqual(secondTopology, firstTopology) {
		t.Fatal("Build() topology differs for identical source, config, and seed")
	}
	assertTopologyInvariants(t, first.Topology())
}

func TestBuildMatchesReversePruningBaselineTopology(t *testing.T) {
	t.Parallel()

	const rows = 512
	values := make([][]float32, rows)
	for row := range rows {
		values[row] = []float32{
			float32((row*17)%101) / 101,
			float32((row*31)%103) / 103,
			float32((row*47)%107) / 107,
			float32((row*61)%109) / 109,
		}
	}
	spec, err := vector.NewSpec(4, vector.MetricL2Squared)
	if err != nil {
		t.Fatal(err)
	}
	store, err := vector.NewMatrix(spec.Dimensions(), spec.Metric(), values)
	if err != nil {
		t.Fatal(err)
	}
	index, err := Build(t.Context(), store, Config{
		Build:  BuildConfig{MaxNeighbors: 8, EfConstruction: 32, Seed: 7},
		Search: SearchConfig{EfSearch: 32, VisitLimit: rows},
	})
	if err != nil {
		t.Fatal(err)
	}

	fingerprint := sha256.Sum256([]byte(fmt.Sprintf("%#v", dumpTopology(index.Topology()))))
	const baseline = "4b75252310bb8511ebdc676f65809bd89d26ba87a13bae9798ee03ff4eab1494"
	if got := fmt.Sprintf("%x", fingerprint); got != baseline {
		t.Fatalf("topology fingerprint = %s, want baseline %s", got, baseline)
	}
}

func TestBuildRecallAtTen(t *testing.T) {
	t.Parallel()

	const (
		rows       = 1_000
		dimensions = 32
		queries    = 50
	)
	values := make([]float32, rows*dimensions)
	randomState := uint64(1)
	for i := range values {
		randomState = randomState*6364136223846793005 + 1442695040888963407
		values[i] = float32(int32(randomState>>32)) / float32(1<<31)
	}
	spec, err := vector.NewSpec(dimensions, vector.MetricL2Squared)
	if err != nil {
		t.Fatal(err)
	}
	store, err := newCanonicalTestMatrix(spec.Dimensions(), spec.Metric(), values)
	if err != nil {
		t.Fatal(err)
	}
	config := Config{
		Build:  BuildConfig{MaxNeighbors: 16, EfConstruction: 64, Seed: 1},
		Search: SearchConfig{EfSearch: 32, VisitLimit: rows},
	}
	index, err := Build(t.Context(), store, config)
	if err != nil {
		t.Fatal(err)
	}

	exact := make([][]nodeOrdinal, queries)
	for queryIndex := range queries {
		queryNode := queryIndex * (rows / queries)
		query := values[queryNode*dimensions : (queryNode+1)*dimensions]
		candidates := make([]candidate, rows)
		for row := range rows {
			candidates[row] = candidate{
				node:     nodeOrdinal(row),
				distance: spec.DistancePreparedValues(query, values[row*dimensions:(row+1)*dimensions]),
			}
		}
		slices.SortFunc(candidates, func(a, c candidate) int {
			if candidateCloser(a, c) {
				return -1
			}
			if candidateCloser(c, a) {
				return 1
			}
			return 0
		})
		exact[queryIndex] = make([]nodeOrdinal, 10)
		for i := range 10 {
			exact[queryIndex][i] = candidates[i].node
		}
	}

	previousRecall := 0.0
	for _, efSearch := range []int{16, 32, 64, 200} {
		matches := 0
		for queryIndex := range queries {
			queryNode := queryIndex * (rows / queries)
			query := values[queryNode*dimensions : (queryNode+1)*dimensions]
			result, err := index.Search(
				t.Context(),
				query,
				10,
				QueryConfig{EfSearch: efSearch, VisitLimit: rows},
			)
			if err != nil {
				t.Fatal(err)
			}
			for _, hit := range result.Hits {
				if slices.Contains(exact[queryIndex], nodeOrdinal(hit.Ordinal)) {
					matches++
				}
			}
		}
		recall := float64(matches) / float64(queries*10)
		t.Logf("efSearch=%d recall@10=%.4f", efSearch, recall)
		if recall < previousRecall {
			t.Fatalf("recall decreased from %.4f to %.4f at efSearch=%d", previousRecall, recall, efSearch)
		}
		previousRecall = recall
	}
	if previousRecall < 0.99 {
		t.Fatalf("recall@10 at efSearch=200 = %.4f, want at least 0.99", previousRecall)
	}
}

func TestBuildCosineTopologyAndRecallAtTen(t *testing.T) {
	t.Parallel()

	const (
		rows       = 300
		dimensions = 768
		queries    = 20
	)
	values := make([]float32, rows*dimensions)
	randomState := uint64(1)
	for i := range values {
		randomState = randomState*6364136223846793005 + 1442695040888963407
		values[i] = float32(int32(randomState>>32)) / float32(1<<31)
	}
	spec, err := vector.NewSpec(dimensions, vector.MetricCosine)
	if err != nil {
		t.Fatal(err)
	}
	for row := range rows {
		value := values[row*dimensions : (row+1)*dimensions]
		if _, err := spec.PrepareInto(value, value); err != nil {
			t.Fatal(err)
		}
	}
	store, err := newCanonicalTestMatrix(spec.Dimensions(), spec.Metric(), values)
	if err != nil {
		t.Fatal(err)
	}
	config := Config{
		Build:  BuildConfig{MaxNeighbors: 16, EfConstruction: 64, Seed: 1},
		Search: SearchConfig{EfSearch: 64, VisitLimit: rows},
	}
	first, err := Build(t.Context(), store, config)
	if err != nil {
		t.Fatal(err)
	}
	second, err := Build(t.Context(), store, config)
	if err != nil {
		t.Fatal(err)
	}
	firstTopology := dumpTopology(first.Topology())
	secondTopology := dumpTopology(second.Topology())
	if !reflect.DeepEqual(firstTopology, secondTopology) {
		t.Fatal("cosine builds with identical inputs and seed produced different topologies")
	}
	assertTopologyInvariants(t, first.Topology())
	fingerprint := sha256.Sum256([]byte(fmt.Sprintf("%#v", firstTopology)))
	const baseline = "84105ac08202977081fbeb0e4816ee192aadb3d5cb86698401ebcfc22e6ad365"
	if got := fmt.Sprintf("%x", fingerprint); got != baseline {
		t.Fatalf("cosine topology fingerprint = %s, want baseline %s", got, baseline)
	}

	matches := 0
	for queryIndex := range queries {
		queryNode := queryIndex * (rows / queries)
		query := values[queryNode*dimensions : (queryNode+1)*dimensions]
		candidates := make([]candidate, rows)
		for row := range rows {
			candidates[row] = candidate{
				node:     nodeOrdinal(row),
				distance: spec.DistancePreparedValues(query, values[row*dimensions:(row+1)*dimensions]),
			}
		}
		slices.SortFunc(candidates, func(a, c candidate) int {
			if candidateCloser(a, c) {
				return -1
			}
			if candidateCloser(c, a) {
				return 1
			}
			return 0
		})
		result, err := first.Search(
			t.Context(),
			query,
			10,
			QueryConfig{EfSearch: 64, VisitLimit: rows},
		)
		if err != nil {
			t.Fatal(err)
		}
		for _, hit := range result.Hits {
			for _, exact := range candidates[:10] {
				if nodeOrdinal(hit.Ordinal) == exact.node {
					matches++
					break
				}
			}
		}
	}
	recall := float64(matches) / float64(queries*10)
	t.Logf("cosine recall@10=%.4f", recall)
	if recall < 0.99 {
		t.Fatalf("cosine recall@10 = %.4f, want at least 0.99", recall)
	}
}

func TestBuildBorrowedMatrixLifetimeAndConcurrentReads(t *testing.T) {
	const (
		rows       = 512
		dimensions = 64
	)
	spec, err := vector.NewSpec(dimensions, vector.MetricL2Squared)
	if err != nil {
		t.Fatal(err)
	}
	values := make([]float32, rows*dimensions)
	for i := range values {
		values[i] = float32(math.Sin(float64(i + 1)))
	}
	store, err := newCanonicalTestMatrix(spec.Dimensions(), spec.Metric(), values)
	if err != nil {
		t.Fatal(err)
	}
	config := Config{
		Build:  BuildConfig{MaxNeighbors: 16, EfConstruction: 64, Seed: 1},
		Search: SearchConfig{EfSearch: 32, VisitLimit: rows},
	}

	done := make(chan struct{})
	started := make(chan struct{})
	readErr := make(chan error, 1)
	var readers sync.WaitGroup
	readers.Add(1)
	go func() {
		defer readers.Done()
		row := make([]float32, dimensions)
		firstRead := true
		for ordinal := 0; ; ordinal = (ordinal + 1) % rows {
			select {
			case <-done:
				return
			default:
			}
			if err := store.ReadInto(t.Context(), vector.Ordinal(ordinal), row); err != nil {
				readErr <- err
				return
			}
			if firstRead {
				close(started)
				firstRead = false
			}
		}
	}()
	<-started
	index, buildErr := Build(t.Context(), store, config)
	close(done)
	readers.Wait()
	select {
	case err := <-readErr:
		t.Fatal(err)
	default:
	}
	if buildErr != nil {
		t.Fatal(buildErr)
	}

	store = nil
	values = nil
	runtime.GC()
	result, err := index.Search(t.Context(), make([]float32, dimensions), 10, QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Hits) != 10 {
		t.Fatalf("Search() returned %d hits after source GC, want 10", len(result.Hits))
	}
}

func assertTopologyInvariants(t *testing.T, topology TopologyView) {
	t.Helper()

	levels := topology.Levels()
	level0Offsets := topology.Level0Offsets()
	level0Links := topology.Level0Links()
	upperNodeOffsets := topology.UpperNodeOffsets()
	upperLinkOffsets := topology.UpperLinkOffsets()
	upperLinks := topology.UpperLinks()
	entry, hasEntry := topology.Entry()
	nodes := levels.Len()
	if nodes == 0 || !hasEntry || int(entry) >= nodes {
		t.Fatalf("entry = (%d, %t), nodes = %d", entry, hasEntry, nodes)
	}
	if level0Offsets.Len() != nodes+1 || upperNodeOffsets.Len() != nodes+1 || upperLinkOffsets.Len() == 0 {
		t.Fatalf(
			"offset lengths = level0:%d upper-nodes:%d upper-links:%d, nodes = %d",
			level0Offsets.Len(),
			upperNodeOffsets.Len(),
			upperLinkOffsets.Len(),
			nodes,
		)
	}
	if level0Offsets.At(0) != 0 || int(level0Offsets.At(nodes)) != level0Links.Len() {
		t.Fatal("level-0 offsets do not cover level-0 links")
	}
	if upperNodeOffsets.At(0) != 0 || int(upperLinkOffsets.At(upperLinkOffsets.Len()-1)) != upperLinks.Len() {
		t.Fatal("upper offsets do not cover upper links")
	}

	maxLevel := uint8(0)
	placements := 0
	for node := range levels.Len() {
		level := levels.At(node)
		maxLevel = max(maxLevel, level)
		if int(upperNodeOffsets.At(node)) != placements {
			t.Fatalf("node %d upper offset = %d, want %d", node, upperNodeOffsets.At(node), placements)
		}
		placements += int(level)
		assertNeighborList(t, topology, node, 0)
		for upperLevel := 1; upperLevel <= int(level); upperLevel++ {
			assertNeighborList(t, topology, node, upperLevel)
		}
	}
	if int(upperNodeOffsets.At(nodes)) != placements || upperLinkOffsets.Len() != placements+1 {
		t.Fatalf("upper placements = %d, offsets = %d", placements, upperLinkOffsets.Len())
	}
	if levels.At(int(entry)) != maxLevel {
		t.Fatalf("entry level = %d, max level = %d", levels.At(int(entry)), maxLevel)
	}
	assertLevel0Connected(t, topology)
}

func assertNeighborList(t *testing.T, topology TopologyView, node, level int) {
	t.Helper()

	levels := topology.Levels()
	var neighbors Uint32View
	var start, end uint32
	build := topology.BuildInfo()
	limit := build.MaxNeighbors
	if level == 0 {
		offsets := topology.Level0Offsets()
		neighbors = topology.Level0Links()
		start = offsets.At(node)
		end = offsets.At(node + 1)
		if end < start || int(end) > neighbors.Len() {
			t.Fatalf("node %d has invalid level-0 range [%d:%d]", node, start, end)
		}
		limit = build.LevelZeroMaxNeighbors
	} else {
		placement := topology.UpperNodeOffsets().At(node) + uint32(level-1)
		offsets := topology.UpperLinkOffsets()
		neighbors = topology.UpperLinks()
		start = offsets.At(int(placement))
		end = offsets.At(int(placement) + 1)
		if end < start || int(end) > neighbors.Len() {
			t.Fatalf("node %d has invalid level-%d range [%d:%d]", node, level, start, end)
		}
	}
	degree := int(end - start)
	if degree > limit {
		t.Fatalf("node %d level %d degree = %d, limit = %d", node, level, degree, limit)
	}
	seen := make(map[uint32]struct{}, degree)
	for position := start; position < end; position++ {
		neighbor := neighbors.At(int(position))
		if int(neighbor) >= levels.Len() || int(neighbor) == node || int(levels.At(int(neighbor))) < level {
			t.Fatalf("node %d level %d has invalid neighbor %d", node, level, neighbor)
		}
		if _, exists := seen[neighbor]; exists {
			t.Fatalf("node %d level %d has duplicate neighbor %d", node, level, neighbor)
		}
		seen[neighbor] = struct{}{}
	}
}

func assertLevel0Connected(t *testing.T, topology TopologyView) {
	t.Helper()

	levels := topology.Levels()
	offsets := topology.Level0Offsets()
	links := topology.Level0Links()
	entry, hasEntry := topology.Entry()
	if !hasEntry {
		t.Fatal("topology has no entry")
	}
	reachable := make([]bool, levels.Len())
	reachable[entry] = true
	queue := []uint32{entry}
	visited := 0
	for len(queue) > 0 {
		node := queue[0]
		queue = queue[1:]
		visited++
		start := offsets.At(int(node))
		end := offsets.At(int(node) + 1)
		for position := start; position < end; position++ {
			neighbor := links.At(int(position))
			if !reachable[neighbor] {
				reachable[neighbor] = true
				queue = append(queue, neighbor)
			}
		}
	}
	if visited != levels.Len() {
		t.Fatalf("level-0 reachable nodes = %d, want %d", visited, levels.Len())
	}
}

type topologyDump struct {
	Dimensions       int
	Metric           vector.Metric
	Normalization    vector.Normalization
	Build            TopologyBuildInfo
	Entry            uint32
	HasEntry         bool
	Levels           []uint8
	Level0Offsets    []uint32
	Level0Links      []uint32
	UpperNodeOffsets []uint32
	UpperLinkOffsets []uint32
	UpperLinks       []uint32
}

func dumpTopology(topology TopologyView) topologyDump {
	entry, hasEntry := topology.Entry()
	return topologyDump{
		Dimensions:       topology.Dimensions(),
		Metric:           topology.Metric(),
		Normalization:    topology.Normalization(),
		Build:            topology.BuildInfo(),
		Entry:            entry,
		HasEntry:         hasEntry,
		Levels:           copyUint8View(topology.Levels()),
		Level0Offsets:    copyUint32View(topology.Level0Offsets()),
		Level0Links:      copyUint32View(topology.Level0Links()),
		UpperNodeOffsets: copyUint32View(topology.UpperNodeOffsets()),
		UpperLinkOffsets: copyUint32View(topology.UpperLinkOffsets()),
		UpperLinks:       copyUint32View(topology.UpperLinks()),
	}
}

func copyUint8View(view Uint8View) []uint8 {
	values := make([]uint8, view.Len())
	view.CopyTo(values, 0)
	return values
}

func copyUint32View(view Uint32View) []uint32 {
	values := make([]uint32, view.Len())
	view.CopyTo(values, 0)
	return values
}
