package vectorsearch

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dariasmyr/fts-engine/v2/benchmarks/internal/vectorsearch/exact"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

func TestDatasetAndHashDeterministic(t *testing.T) {
	for _, kind := range []DatasetKind{DatasetUniform, DatasetClustered, DatasetDuplicate} {
		config := DatasetConfig{Kind: kind, Dimensions: 6, Vectors: 20, Queries: 7, Seed: 42, Clusters: 3}
		first, err := GenerateDataset(config)
		if err != nil {
			t.Fatal(err)
		}
		second, err := GenerateDataset(config)
		if err != nil {
			t.Fatal(err)
		}
		if first.Hash == "" || first.Hash != second.Hash || !equalRows(first.Vectors, second.Vectors) || !equalRows(first.Queries, second.Queries) {
			t.Fatalf("%s dataset is not deterministic: %q != %q", kind, first.Hash, second.Hash)
		}
		changed := config
		changed.Seed++
		third, err := GenerateDataset(changed)
		if err != nil {
			t.Fatal(err)
		}
		if third.Hash == first.Hash {
			t.Fatalf("%s hash did not change with seed", kind)
		}
	}
}

func TestNonclusteredHashIgnoresClusterSetting(t *testing.T) {
	for _, kind := range []DatasetKind{DatasetUniform, DatasetDuplicate} {
		first, err := GenerateDataset(DatasetConfig{Kind: kind, Dimensions: 3, Vectors: 8, Queries: 2, Seed: 4, Clusters: 2, ChunksPerDocument: 2})
		if err != nil {
			t.Fatal(err)
		}
		second, err := GenerateDataset(DatasetConfig{Kind: kind, Dimensions: 3, Vectors: 8, Queries: 2, Seed: 4, Clusters: 99, ChunksPerDocument: 2})
		if err != nil {
			t.Fatal(err)
		}
		if first.Config.Clusters != 0 || second.Config.Clusters != 0 || first.Hash != second.Hash {
			t.Fatalf("%s retained irrelevant cluster provenance: first=%+v second=%+v", kind, first.Config, second.Config)
		}
	}
}

func TestDuplicateDatasetContainsDuplicatesAndHeldOutQueries(t *testing.T) {
	dataset, err := GenerateDataset(DatasetConfig{Kind: DatasetDuplicate, Dimensions: 4, Vectors: 16, Queries: 5, Seed: 9})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(dataset.Vectors[0], dataset.Vectors[4]) {
		t.Fatal("duplicate dataset did not repeat its base vectors")
	}
	for queryIndex, query := range dataset.Queries {
		for vectorIndex, value := range dataset.Vectors {
			if slices.Equal(query, value) {
				t.Fatalf("held-out query %d equals stored vector %d", queryIndex, vectorIndex)
			}
		}
	}
}

func TestStrictRecallAtKUsesOrdinalIntersectionAndStrictDenominator(t *testing.T) {
	want := []vector.Hit{{Ordinal: 1}, {Ordinal: 2}, {Ordinal: 3}, {Ordinal: 4}}
	got := []vector.Hit{{Ordinal: 4}, {Ordinal: 2}, {Ordinal: 9}}
	if recall := StrictRecallAtK(got, want, 4); recall != 0.5 {
		t.Fatalf("recall = %v, want 0.5", recall)
	}
	if recall := StrictRecallAtK(got[:1], want, 4); recall != 0.25 {
		t.Fatalf("short result recall = %v, want 0.25", recall)
	}
	if recall := StrictRecallAtK(got, want, 0); recall != 0 {
		t.Fatalf("zero-k recall = %v, want 0", recall)
	}
	if recall := StrictRecallAtK(want[:2], want[:2], 10); recall != 1 {
		t.Fatalf("sparse eligible recall = %v, want 1", recall)
	}
	if recall := StrictRecallAtK(nil, nil, 10); recall != 1 {
		t.Fatalf("empty eligible recall = %v, want 1", recall)
	}
}

func TestDeterministicFilterSelectivityAndNesting(t *testing.T) {
	full, fullReport, err := deterministicFilter(101, 1, 7)
	if err != nil {
		t.Fatal(err)
	}
	half, halfReport, err := deterministicFilter(101, 0.5, 7)
	if err != nil {
		t.Fatal(err)
	}
	onePercent, oneReport, err := deterministicFilter(101, 0.01, 7)
	if err != nil {
		t.Fatal(err)
	}
	if full.AllowedOrdinalCount() != 101 || fullReport.EligibleOrdinals != 101 || half.AllowedOrdinalCount() != 51 || halfReport.EligibleOrdinals != 51 || onePercent.AllowedOrdinalCount() != 2 || oneReport.EligibleOrdinals != 2 {
		t.Fatalf("filter cardinalities full=%+v half=%+v one=%+v", fullReport, halfReport, oneReport)
	}
	for ordinal := range 101 {
		if onePercent.Allows(vector.Ordinal(ordinal)) && !half.Allows(vector.Ordinal(ordinal)) {
			t.Fatalf("1%% filter ordinal %d is absent from nested 50%% filter", ordinal)
		}
	}
}

func TestDocumentRecallAndCardinality(t *testing.T) {
	want := []vector.Hit{{Ordinal: 0}, {Ordinal: 1}, {Ordinal: 4}, {Ordinal: 2}}
	got := []vector.Hit{{Ordinal: 1}, {Ordinal: 5}, {Ordinal: 8}}
	if recall := DocumentRecallAtK(got, want, 3, 2); recall != 2.0/3.0 {
		t.Fatalf("document recall = %v, want %v", recall, 2.0/3.0)
	}
	if cardinality := documentCardinality(want, 3, 2); cardinality != 3 {
		t.Fatalf("document cardinality = %d, want 3", cardinality)
	}
}

func TestExactTruthGroupsOverAllEligibleChunks(t *testing.T) {
	searcher, err := exact.New([][]float32{{0}, {0.1}, {0.2}, {0.3}, {0.4}}, 1, vector.MetricL2Squared, 5)
	if err != nil {
		t.Fatal(err)
	}
	config := Config{K: 3, ChunksPerDocument: 2, FilterSelectivities: []float64{1}, FilterSeed: 1}
	truth, err := exactTruthSweeps(context.Background(), searcher, [][]float32{{0}}, config)
	if err != nil {
		t.Fatal(err)
	}
	if len(truth) != 1 || len(truth[0].hits) != 1 || len(truth[0].hits[0]) != 5 {
		t.Fatalf("exact truth did not retain all eligible chunks: %+v", truth)
	}
	if cardinality := documentCardinality(truth[0].hits[0], config.K, config.ChunksPerDocument); cardinality != 3 {
		t.Fatalf("exact grouped cardinality = %d, want 3", cardinality)
	}
}

func TestPercentileNearestRankWithoutMutatingInput(t *testing.T) {
	values := []time.Duration{5, 1, 4, 2, 3}
	original := slices.Clone(values)
	if got := Percentile(values, 0.50); got != 3 {
		t.Fatalf("p50 = %v, want 3", got)
	}
	if got := Percentile(values, 0.95); got != 5 {
		t.Fatalf("p95 = %v, want 5", got)
	}
	if !slices.Equal(values, original) {
		t.Fatalf("percentile mutated input: %v", values)
	}
	if got := Percentile(nil, 0.50); got != 0 {
		t.Fatalf("empty percentile = %v", got)
	}
}

func TestReportJSON(t *testing.T) {
	report := Report{SchemaVersion: SchemaVersion, Benchmark: BenchmarkName, Runs: []RunReport{{
		Dataset:      DatasetReport{Kind: DatasetUniform, Hash: "abc", Metric: "l2_squared", Dimensions: 4, VectorCount: 8, QueryCount: 2},
		StorageStats: StorageStatsReport{GraphFileBytes: 123},
		Request: RequestParameters{K: 2, ConfiguredEfSearch: 1, AppliedEfSearch: 2, VisitLimit: 8,
			ResultFilter: FilterParametersReport{RequestedSelectivity: 1, EffectiveSelectivity: 1, EligibleOrdinals: 8, Method: "all_ordinals"}},
		Mode: "hnsw_ann",
	}}}
	var output bytes.Buffer
	if err := WriteJSON(&output, report); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), `"configured_ef_search": 1`) ||
		!strings.Contains(output.String(), `"applied_ef_search": 2`) {
		t.Fatalf("report omitted ef search diagnostics:\n%s", output.String())
	}
	var decoded Report
	if err := json.Unmarshal(output.Bytes(), &decoded); err != nil {
		t.Fatalf("invalid report JSON: %v\n%s", err, output.String())
	}
	if decoded.SchemaVersion != SchemaVersion || decoded.Benchmark != BenchmarkName || len(decoded.Runs) != 1 ||
		decoded.Runs[0].Dataset.Hash != "abc" || decoded.Runs[0].StorageStats.GraphFileBytes != 123 {
		t.Fatalf("decoded report = %+v", decoded)
	}
}

func TestTableDisplaysSubPercentSelectivity(t *testing.T) {
	report := Report{Runs: []RunReport{{
		Dataset: DatasetReport{Kind: DatasetUniform, Metric: "l2_squared"},
		Request: RequestParameters{ResultFilter: FilterParametersReport{EffectiveSelectivity: 0.001}},
	}}}
	var output bytes.Buffer
	if err := WriteTable(&output, report); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), "0.1%") {
		t.Fatalf("table omitted 0.1%% selectivity:\n%s", output.String())
	}
}

func TestSmokeRunner(t *testing.T) {
	config := Config{
		DatasetKinds:        []DatasetKind{DatasetUniform, DatasetClustered, DatasetDuplicate},
		Metrics:             []vector.Metric{vector.MetricL2Squared},
		Dimensions:          4,
		VectorCount:         32,
		QueryCount:          5,
		DatasetSeed:         3,
		Clusters:            3,
		ChunksPerDocument:   2,
		K:                   3,
		MaxNeighbors:        []int{2},
		EfConstruction:      []int{8},
		EfSearch:            []int{1, 8},
		BuildSeeds:          []uint64{7, 11},
		FilterSelectivities: []float64{1, 0.5, 0.1, 0.01, 0.001},
		FilterSeed:          5,
		VisitLimit:          32,
	}
	var progress []Progress
	config.Progress = func(update Progress) {
		progress = append(progress, update)
	}
	report, err := Run(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	wantRuns := len(config.DatasetKinds) * len(config.EfSearch) * len(config.BuildSeeds) * len(config.FilterSelectivities)
	if len(report.Runs) != wantRuns {
		t.Fatalf("runs = %d, want %d", len(report.Runs), wantRuns)
	}
	wantBuilds := len(config.DatasetKinds) * len(config.Metrics) * len(config.MaxNeighbors) * len(config.EfConstruction) * len(config.BuildSeeds)
	if len(progress) != wantBuilds {
		t.Fatalf("progress callbacks = %d, want %d", len(progress), wantBuilds)
	}
	for i, update := range progress {
		if update.Build != i+1 || update.Builds != wantBuilds || update.Order.Name != buildOrderAscending || update.BuildPath != buildPathProduction {
			t.Fatalf("progress %d = %+v", i, update)
		}
	}
	for i, run := range report.Runs {
		if run.Mode != "hnsw_ann" {
			t.Fatalf("run %d did not force HNSW: %+v", i, run)
		}
		if run.BuildOrder.Name != buildOrderAscending || run.BuildPath != buildPathProduction || run.Dataset.GeneratorVersion != SyntheticGeneratorVersion {
			t.Fatalf("run %d provenance = path %q generator %q", i, run.BuildPath, run.Dataset.GeneratorVersion)
		}
		if run.Request.AppliedEfSearch != min(max(config.K, run.Request.ConfiguredEfSearch), config.VectorCount) {
			t.Fatalf("run %d efSearch = %+v", i, run.Request)
		}
		if run.GraphStats.VectorCount != config.VectorCount || run.StorageStats.VectorRows != config.VectorCount {
			t.Fatalf("run %d cardinality mismatch: graph=%+v storage=%+v", i, run.GraphStats, run.StorageStats)
		}
		if run.StorageStats.GraphFileBytes == 0 {
			t.Fatalf("run %d graph file bytes = 0", i)
		}
		wantRAMBytes := run.StorageStats.VectorBytes + run.StorageStats.NodeMetadataBytes +
			run.StorageStats.OffsetBytes + run.StorageStats.LinkBytes
		if run.StorageStats.TotalBytes != wantRAMBytes {
			t.Fatalf("run %d total bytes = %d, want RAM bytes %d", i, run.StorageStats.TotalBytes, wantRAMBytes)
		}
		if run.Quality.QueryCount != config.QueryCount || run.Quality.MeanRecallAtK < 0 || run.Quality.MeanRecallAtK > 1 {
			t.Fatalf("run %d quality = %+v", i, run.Quality)
		}
	}

	config.DatasetKinds = config.DatasetKinds[:1]
	config.EfSearch = config.EfSearch[:1]
	config.BuildSeeds = config.BuildSeeds[:1]
	config.FilterSelectivities = []float64{1}
	config.VisitLimit = 1
	limitedReport, err := Run(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	if limitedReport.Runs[0].SearchOutcome.IncompleteRate == 0 || limitedReport.Runs[0].SearchOutcome.VisitLimitTerminationRate == 0 {
		t.Fatalf("visit-limit outcome was not recorded: %+v", limitedReport.Runs[0].SearchOutcome)
	}
}

func TestRunReusesDiagnosticsWithoutAliasingReportSlices(t *testing.T) {
	config := Config{
		DatasetKinds:        []DatasetKind{DatasetUniform},
		Metrics:             []vector.Metric{vector.MetricL2Squared},
		Dimensions:          4,
		VectorCount:         32,
		QueryCount:          3,
		DatasetSeed:         3,
		ChunksPerDocument:   2,
		K:                   3,
		MaxNeighbors:        []int{2},
		EfConstruction:      []int{8},
		EfSearch:            []int{3, 8},
		BuildSeeds:          []uint64{7},
		FilterSelectivities: []float64{1, 0.5, 0.1},
		FilterSeed:          5,
		VisitLimit:          32,
	}
	report, err := Run(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Runs) != len(config.EfSearch)*len(config.FilterSelectivities) {
		t.Fatalf("runs = %d", len(report.Runs))
	}
	first := report.Runs[0]
	for i, run := range report.Runs[1:] {
		if run.BuildInfo != first.BuildInfo || run.StorageStats != first.StorageStats || !equalGraphStats(run.GraphStats, first.GraphStats) {
			t.Fatalf("run %d build diagnostics differ: first=%+v run=%+v", i+1, first, run)
		}
	}
	if len(report.Runs[0].GraphStats.LevelNodeCounts) == 0 || len(report.Runs[1].GraphStats.LevelNodeCounts) == 0 {
		t.Fatal("graph level counts are empty")
	}
	want := report.Runs[1].GraphStats.LevelNodeCounts[0]
	report.Runs[0].GraphStats.LevelNodeCounts[0]++
	if got := report.Runs[1].GraphStats.LevelNodeCounts[0]; got != want {
		t.Fatalf("mutating one run changed another: got %d, want %d", got, want)
	}
}

func equalGraphStats(a, b GraphStatsReport) bool {
	return a.NodeCount == b.NodeCount &&
		a.VectorCount == b.VectorCount &&
		a.MaxLevel == b.MaxLevel &&
		slices.Equal(a.LevelNodeCounts, b.LevelNodeCounts) &&
		slices.Equal(a.LevelLinkCounts, b.LevelLinkCounts) &&
		a.ReachableNodes == b.ReachableNodes &&
		a.UnreachableNodes == b.UnreachableNodes &&
		a.ZeroDegreeNodes == b.ZeroDegreeNodes
}

func TestQualityGateSmokeRunner(t *testing.T) {
	config := Config{
		DatasetKinds:        []DatasetKind{DatasetUniform, DatasetClustered, DatasetDuplicate},
		Metrics:             []vector.Metric{vector.MetricL2Squared, vector.MetricCosine},
		Dimensions:          4,
		VectorCount:         64,
		QueryCount:          8,
		DatasetSeed:         19,
		Clusters:            4,
		ChunksPerDocument:   2,
		K:                   5,
		MaxNeighbors:        []int{8},
		EfConstruction:      []int{32},
		EfSearch:            []int{64},
		BuildSeeds:          []uint64{23},
		FilterSelectivities: []float64{1},
		FilterSeed:          7,
		VisitLimit:          64,
	}
	report, err := Run(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	gates := make([]QualityGate, 0, len(config.DatasetKinds)*len(config.Metrics))
	for _, dataset := range config.DatasetKinds {
		for _, metric := range config.Metrics {
			gates = append(gates, QualityGate{
				Dataset: dataset, Metric: metric.String(), AppliedEfSearch: 64,
				MinRecallAtK: 0.90, MinDocumentRecallAtK: 0.90, RequireComplete: true,
			})
		}
	}
	if failures := CheckQualityGates(report, gates); len(failures) != 0 {
		for _, failure := range failures {
			t.Errorf("quality gate failed dataset=%s metric=%s ef=%d metric=%s got=%v expected=%v", failure.Run.Dataset.Kind, failure.Run.Dataset.Metric, failure.Run.Request.AppliedEfSearch, failure.Metric, failure.Got, failure.Expected)
		}
	}
}

func TestBuildTimingSeparatesProgressCallback(t *testing.T) {
	dataset, err := GenerateDataset(DatasetConfig{Kind: DatasetUniform, Dimensions: 2, Vectors: 8, Queries: 1, Seed: 2})
	if err != nil {
		t.Fatal(err)
	}
	searcher, err := exact.New(dataset.Vectors, 2, vector.MetricL2Squared, 1)
	if err != nil {
		t.Fatal(err)
	}
	config := hnsw.Config{
		Build:  hnsw.BuildConfig{MaxNeighbors: 2, EfConstruction: 4, Seed: 1},
		Search: hnsw.SearchConfig{EfSearch: 1, VisitLimit: 8},
	}
	_, timing, err := buildReader(context.Background(), searcher, config, Progress{}, func(Progress) {
		time.Sleep(100 * time.Microsecond)
	})
	if err != nil {
		t.Fatal(err)
	}
	if timing.ProgressDuration <= 0 || timing.WallDuration < timing.ProgressDuration || timing.Duration != timing.WallDuration-timing.ProgressDuration {
		t.Fatalf("build timing = %+v", timing)
	}
}

func equalRows(left, right [][]float32) bool {
	return slices.EqualFunc(left, right, func(a, b []float32) bool { return slices.Equal(a, b) })
}
