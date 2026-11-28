package vectorsearch

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/dariasmyr/fts-engine/v2/benchmarks/internal/vectorsearch/exact"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

const BuildPathProduction = "hnsw.Build"

type Config struct {
	DatasetKinds        []DatasetKind
	Metrics             []vector.Metric
	Dimensions          int
	VectorCount         int
	QueryCount          int
	DatasetSeed         uint64
	Clusters            int
	ChunksPerDocument   int
	K                   int
	MaxNeighbors        []int
	EfConstruction      []int
	EfSearch            []int
	BuildSeeds          []uint64
	BuildOrders         []BuildOrder
	FilterSelectivities []float64
	FilterSeed          uint64
	VisitLimit          int
	Progress            func(Progress)
}

type Progress struct {
	Dataset        DatasetKind
	Metric         string
	Build          int
	Builds         int
	MaxNeighbors   int
	EfConstruction int
	Seed           uint64
	Order          BuildOrder
	BuildPath      string
}

type buildTiming struct {
	Duration         time.Duration
	WallDuration     time.Duration
	ProgressDuration time.Duration
}

type truthSweep struct {
	filter resultFilter
	report FilterParametersReport
	hits   [][]Hit
}

func DefaultConfig() Config {
	return Config{
		DatasetKinds:        []DatasetKind{DatasetUniform, DatasetClustered, DatasetDuplicate},
		Metrics:             []vector.Metric{vector.MetricL2Squared, vector.MetricCosine},
		Dimensions:          32,
		VectorCount:         1_000,
		QueryCount:          100,
		DatasetSeed:         1,
		Clusters:            8,
		ChunksPerDocument:   4,
		K:                   10,
		MaxNeighbors:        []int{8, 16},
		EfConstruction:      []int{32, 64},
		EfSearch:            []int{16, 32, 64},
		BuildSeeds:          []uint64{1, 2},
		BuildOrders:         []BuildOrder{{Name: "ascending"}},
		FilterSelectivities: []float64{1, 0.5, 0.1, 0.01, 0.001},
		FilterSeed:          1,
		VisitLimit:          1_000,
	}
}

func Run(ctx context.Context, config Config) (Report, error) {
	if ctx == nil {
		return Report{}, vector.ErrNilContext
	}
	if err := validateConfig(config); err != nil {
		return Report{}, err
	}
	report := Report{SchemaVersion: SchemaVersion, Benchmark: BenchmarkName}
	builds := len(config.DatasetKinds) * len(config.Metrics) * len(config.MaxNeighbors) * len(config.EfConstruction) * len(config.BuildSeeds) * len(config.BuildOrders)
	buildNumber := 0
	for _, kind := range config.DatasetKinds {
		dataset, err := GenerateDataset(DatasetConfig{
			Kind: kind, Dimensions: config.Dimensions, Vectors: config.VectorCount,
			Queries: config.QueryCount, Seed: config.DatasetSeed, Clusters: config.Clusters,
			ChunksPerDocument: config.ChunksPerDocument,
		})
		if err != nil {
			return Report{}, err
		}
		for _, metric := range config.Metrics {
			searcher, err := exact.New(dataset.Vectors, config.Dimensions, metric, config.VectorCount)
			if err != nil {
				return Report{}, fmt.Errorf("vectorsearch: build exact searcher: %w", err)
			}
			truth, err := exactTruthSweeps(ctx, searcher, dataset.Queries, config)
			if err != nil {
				return Report{}, err
			}
			for _, order := range config.BuildOrders {
				for _, maxNeighbors := range config.MaxNeighbors {
					for _, efConstruction := range config.EfConstruction {
						for _, seed := range config.BuildSeeds {
							buildNumber++
							runs, err := runBuild(ctx, config, dataset, metric, order, searcher, truth, maxNeighbors, efConstruction, seed, buildNumber, builds)
							if err != nil {
								return Report{}, err
							}
							report.Runs = append(report.Runs, runs...)
						}
					}
				}
			}
		}
	}
	return report, nil
}

func runBuild(ctx context.Context, config Config, dataset Dataset, metric vector.Metric, order BuildOrder, searcher *exact.Searcher, truth []truthSweep, maxNeighbors, efConstruction int, seed uint64, buildNumber, builds int) ([]RunReport, error) {
	hnswConfig := hnsw.Config{
		Build: hnsw.BuildConfig{
			MaxNeighbors: maxNeighbors, EfConstruction: efConstruction, Seed: seed,
		},
		Search: hnsw.SearchConfig{
			EfSearch: max(config.K, config.EfSearch[0]), VisitLimit: config.VisitLimit,
		},
	}
	progress := Progress{
		Dataset: dataset.Config.Kind, Metric: metric.String(), Build: buildNumber, Builds: builds,
		MaxNeighbors: maxNeighbors, EfConstruction: efConstruction, Seed: seed, Order: order,
	}
	reader, buildPath, timing, err := buildReader(ctx, searcher, order, hnswConfig, progress, config.Progress)
	if err != nil {
		return nil, err
	}

	runs := make([]RunReport, 0, len(config.EfSearch)*len(truth))
	for _, configuredEfSearch := range config.EfSearch {
		for _, filteredTruth := range truth {
			run, err := runQueries(ctx, config, dataset, metric, order, buildPath, reader, filteredTruth, hnswConfig, timing, configuredEfSearch)
			if err != nil {
				return nil, err
			}
			runs = append(runs, run)
		}
	}
	return runs, nil
}

func buildReader(ctx context.Context, searcher *exact.Searcher, order BuildOrder, config hnsw.Config, progress Progress, callback func(Progress)) (*hnsw.Index, string, buildTiming, error) {
	buildPath := BuildPathProduction
	progress.BuildPath = buildPath
	var callbackDuration time.Duration
	started := time.Now()
	var reader *hnsw.Index
	var err error
	if order.Name != "ascending" {
		err = fmt.Errorf("vectorsearch: unknown build order %q", order.Name)
	} else {
		reader, err = hnsw.Build(ctx, searcher.Store(), config)
	}
	if callback != nil {
		callbackStarted := time.Now()
		callback(progress)
		callbackDuration = time.Since(callbackStarted)
	}
	wallDuration := time.Since(started)
	timing := buildTiming{
		Duration: wallDuration - callbackDuration, WallDuration: wallDuration, ProgressDuration: callbackDuration,
	}
	if timing.Duration < 0 {
		timing.Duration = 0
	}
	if err != nil {
		return nil, buildPath, timing, fmt.Errorf("vectorsearch: %s build: %w", buildPath, err)
	}
	return reader, buildPath, timing, nil
}

func ordinalOrder(count int, seed uint64) []int {
	order := make([]int, count)
	for i := range order {
		order[i] = i
	}
	rng := newRNG(seed, 0x6275696c646f7264)
	rng.Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })
	return order
}

func runQueries(ctx context.Context, config Config, dataset Dataset, metric vector.Metric, order BuildOrder, buildPath string, reader *hnsw.Index, truth truthSweep, hnswConfig hnsw.Config, timing buildTiming, configuredEfSearch int) (RunReport, error) {
	latencies := make([]time.Duration, len(dataset.Queries))
	var recall, documentRecall, exactDocuments, annDocuments float64
	var visited, expanded, distances, rejected, incomplete, visitLimit int
	var appliedEfSearch int
	request := hnsw.QueryConfig{EfSearch: configuredEfSearch, VisitLimit: config.VisitLimit, ResultFilter: truth.filter}
	for i, query := range dataset.Queries {
		started := time.Now()
		result, err := reader.Search(ctx, query, config.K, request)
		latencies[i] = time.Since(started)
		if err != nil {
			return RunReport{}, fmt.Errorf("vectorsearch: search query %d: %w", i, err)
		}
		annHits := hnswHits(result.Hits)
		recall += StrictRecallAtK(annHits, truth.hits[i], config.K)
		documentRecall += DocumentRecallAtK(annHits, truth.hits[i], config.K, config.ChunksPerDocument)
		exactDocuments += float64(documentCardinality(truth.hits[i], config.K, config.ChunksPerDocument))
		annDocuments += float64(documentCardinality(annHits, config.K, config.ChunksPerDocument))
		visited += result.Stats.VisitedNodes
		expanded += result.Stats.ExpandedNodes
		distances += result.Stats.DistanceComputations
		rejected += result.Stats.RejectedNodes
		appliedEfSearch = result.Stats.AppliedEfSearch
		if result.Incomplete {
			incomplete++
		}
		if result.Stats.Termination == hnsw.TerminationVisitLimit {
			visitLimit++
		}
	}
	count := float64(len(dataset.Queries))
	buildInfo, graph, storage := benchmarkIndexStats(reader)
	run := RunReport{
		Dataset: DatasetReport{
			Kind: dataset.Config.Kind, Hash: dataset.Hash, Metric: metric.String(), Dimensions: dataset.Config.Dimensions,
			VectorCount: len(dataset.Vectors), QueryCount: len(dataset.Queries), Seed: dataset.Config.Seed, Clusters: dataset.Config.Clusters,
			GeneratorVersion: SyntheticGeneratorVersion, ChunksPerDocument: dataset.Config.ChunksPerDocument,
			DocumentCount: (len(dataset.Vectors) + dataset.Config.ChunksPerDocument - 1) / dataset.Config.ChunksPerDocument,
		},
		BuildOrder: order,
		BuildPath:  buildPath,
		BuildParameters: BuildParameters{
			Dimensions: dataset.Config.Dimensions, Metric: metric.String(), MaxVectors: config.VectorCount,
			MaxVectorBytes: uint64(config.VectorCount) * uint64(dataset.Config.Dimensions) * 4, MaxNeighbors: hnswConfig.Build.MaxNeighbors,
			EfConstruction: hnswConfig.Build.EfConstruction, Seed: hnswConfig.Build.Seed,
		},
		BuildInfo: BuildInfoReport{
			BuildVersion: buildInfo.BuildVersion, LevelGeneratorVersion: buildInfo.LevelGeneratorVersion,
			MaxNeighbors: buildInfo.MaxNeighbors, LevelZeroMaxNeighbors: buildInfo.LevelZeroMaxNeighbors,
			EfConstruction: buildInfo.EfConstruction, Seed: buildInfo.Seed,
		},
		SearchParameters: SearchParameters{
			DefaultEfSearch: hnswConfig.Search.EfSearch, MaxEfSearch: maxSlice(config.EfSearch),
			DefaultVisitLimit: hnswConfig.Search.VisitLimit, MaxVisitLimit: config.VisitLimit, MaxK: config.K,
		},
		Request: RequestParameters{
			K: config.K, ConfiguredEfSearch: configuredEfSearch, AppliedEfSearch: appliedEfSearch,
			VisitLimit: config.VisitLimit, ResultFilter: truth.report,
		},
		GraphStats: GraphStatsReport{
			NodeCount: graph.NodeCount, VectorCount: graph.VectorCount, MaxLevel: graph.MaxLevel,
			LevelNodeCounts: graph.LevelNodeCounts, LevelLinkCounts: graph.LevelLinkCounts,
			ReachableNodes: graph.ReachableNodes, UnreachableNodes: graph.UnreachableNodes, ZeroDegreeNodes: graph.ZeroDegreeNodes,
		},
		StorageStats: StorageStatsReport{
			VectorRows: storage.VectorRows, GraphNodes: storage.GraphNodes, LevelPlacements: storage.LevelPlacements,
			DirectedLinks: storage.DirectedLinks, VectorBytes: storage.VectorBytes, NodeMetadataBytes: storage.NodeMetadataBytes,
			OffsetBytes: storage.OffsetBytes, LinkBytes: storage.LinkBytes, GraphFileBytes: storage.GraphFileBytes, TotalBytes: storage.TotalBytes,
		},
		BuildDurationNS: timing.Duration.Nanoseconds(), BuildWallDurationNS: timing.WallDuration.Nanoseconds(),
		ProgressCallbackDurationNS: timing.ProgressDuration.Nanoseconds(),
		Latency: LatencyReport{
			P50NS: Percentile(latencies, 0.50).Nanoseconds(), P95NS: Percentile(latencies, 0.95).Nanoseconds(),
			P99NS: Percentile(latencies, 0.99).Nanoseconds(),
		},
		Quality: QualityReport{
			K: config.K, QueryCount: len(dataset.Queries), MeanRecallAtK: recall / count,
			MeanDocumentRecallAtK: documentRecall / count, MeanExactDocumentCardinalityAtK: exactDocuments / count,
			MeanANNDocumentCardinalityAtK: annDocuments / count,
		},
		SearchWork: SearchWorkReport{
			AverageVisitedNodes: float64(visited) / count, AverageExpandedNodes: float64(expanded) / count,
			AverageDistanceComputations: float64(distances) / count, AverageRejectedNodes: float64(rejected) / count,
		},
		SearchOutcome: SearchOutcomeReport{
			IncompleteRate: float64(incomplete) / count, VisitLimitTerminationRate: float64(visitLimit) / count,
		},
		Mode: "hnsw_ann",
	}
	return run, nil
}

func exactTruthSweeps(ctx context.Context, searcher *exact.Searcher, queries [][]float32, config Config) ([]truthSweep, error) {
	truth := make([]truthSweep, 0, len(config.FilterSelectivities))
	for _, selectivity := range config.FilterSelectivities {
		filter, report, err := deterministicFilter(searcher.Len(), selectivity, config.FilterSeed)
		if err != nil {
			return nil, err
		}
		hits := make([][]Hit, len(queries))
		for i, query := range queries {
			result, err := searcher.Search(ctx, query, searcher.Len(), exact.Options{ResultFilter: filter})
			if err != nil {
				return nil, fmt.Errorf("vectorsearch: exact query %d at selectivity %g: %w", i, selectivity, err)
			}
			hits[i] = exactHits(result.Hits)
		}
		truth = append(truth, truthSweep{filter: filter, report: report, hits: hits})
	}
	return truth, nil
}

func deterministicFilter(count int, selectivity float64, seed uint64) (resultFilter, FilterParametersReport, error) {
	eligible := min(count, max(1, int(math.Ceil(float64(count)*selectivity))))
	report := FilterParametersReport{
		RequestedSelectivity: selectivity, EffectiveSelectivity: float64(eligible) / float64(count),
		EligibleOrdinals: eligible, Seed: seed, Method: "deterministic_ordinal_permutation_prefix",
	}
	if eligible == count {
		report.Seed = 0
		report.Method = "all_ordinals"
		filter := newFullOrdinalFilter(uint32(count))
		return filter, report, nil
	}
	order := ordinalOrder(count, seed^0x66696c746572)
	allowed := make([]vector.Ordinal, eligible)
	for i, ordinal := range order[:eligible] {
		allowed[i] = vector.Ordinal(ordinal)
	}
	filter, err := newOrdinalFilter(uint32(count), allowed...)
	if err != nil {
		return nil, FilterParametersReport{}, fmt.Errorf("vectorsearch: construct result filter: %w", err)
	}
	return filter, report, nil
}

func DocumentRecallAtK(got, want []Hit, k, chunksPerDocument int) float64 {
	if k <= 0 || chunksPerDocument <= 0 {
		return 0
	}
	wantDocuments := topDocumentSet(want, k, chunksPerDocument)
	if len(wantDocuments) == 0 {
		return 1
	}
	gotDocuments := topDocumentSet(got, k, chunksPerDocument)
	matches := 0
	for document := range wantDocuments {
		if _, ok := gotDocuments[document]; ok {
			matches++
		}
	}
	return float64(matches) / float64(len(wantDocuments))
}

func documentCardinality(hits []Hit, k, chunksPerDocument int) int {
	return len(topDocumentSet(hits, k, chunksPerDocument))
}

// topDocumentSet groups the distance-ordered chunk stream by the best chunk per
// document, then retains the first k documents.
func topDocumentSet(hits []Hit, k, chunksPerDocument int) map[int]struct{} {
	documents := make(map[int]struct{}, min(k, len(hits)))
	for _, hit := range hits {
		documents[int(hit.Ordinal)/chunksPerDocument] = struct{}{}
		if len(documents) == k {
			break
		}
	}
	return documents
}

func validateConfig(config Config) error {
	if configListsEmpty(config) {
		return fmt.Errorf("vectorsearch: dataset, metric, filter, and parameter sweeps must not be empty")
	}
	if config.Dimensions <= 0 || config.VectorCount <= 0 || config.QueryCount <= 0 || config.K <= 0 || config.K > config.VectorCount {
		return fmt.Errorf("vectorsearch: invalid dimensions, counts, or k")
	}
	if config.ChunksPerDocument <= 0 {
		return fmt.Errorf("vectorsearch: chunks per document must be positive")
	}
	if config.VisitLimit <= 0 || config.VisitLimit > config.VectorCount {
		return fmt.Errorf("vectorsearch: visit limit must be in [1, vector count]")
	}
	for _, metric := range config.Metrics {
		if !metric.Valid() {
			return fmt.Errorf("vectorsearch: invalid metric %d", metric)
		}
	}
	for _, order := range config.BuildOrders {
		if order.Name != "ascending" {
			return fmt.Errorf("vectorsearch: unknown build order %q", order.Name)
		}
	}
	for _, maxNeighbors := range config.MaxNeighbors {
		for _, efConstruction := range config.EfConstruction {
			if maxNeighbors < 2 || efConstruction < maxNeighbors {
				return fmt.Errorf("vectorsearch: ef construction must be >= max neighbors >= 2")
			}
		}
	}
	for _, efSearch := range config.EfSearch {
		if efSearch <= 0 {
			return fmt.Errorf("vectorsearch: configured ef search must be positive")
		}
	}
	for _, selectivity := range config.FilterSelectivities {
		if selectivity <= 0 || selectivity > 1 || math.IsNaN(selectivity) {
			return fmt.Errorf("vectorsearch: filter selectivity must be in (0, 1]")
		}
	}
	return nil
}

func configListsEmpty(config Config) bool {
	return len(config.DatasetKinds) == 0 || len(config.Metrics) == 0 || len(config.MaxNeighbors) == 0 ||
		len(config.EfConstruction) == 0 || len(config.EfSearch) == 0 || len(config.BuildSeeds) == 0 ||
		len(config.BuildOrders) == 0 || len(config.FilterSelectivities) == 0
}

func maxSlice(values []int) int {
	maximum := values[0]
	for _, value := range values[1:] {
		maximum = max(maximum, value)
	}
	return maximum
}

func benchmarkIndexStats(index *hnsw.Index) (BuildInfoReport, GraphStatsReport, StorageStatsReport) {
	graphView := index.Graph()
	buildInfo := graphView.BuildInfo()
	build := BuildInfoReport{
		BuildVersion:          buildInfo.BuildVersion,
		LevelGeneratorVersion: buildInfo.LevelGeneratorVersion,
		MaxNeighbors:          buildInfo.MaxNeighbors,
		LevelZeroMaxNeighbors: buildInfo.LevelZeroMaxNeighbors,
		EfConstruction:        buildInfo.EfConstruction,
		Seed:                  buildInfo.Seed,
	}
	levels := graphView.Levels()
	level0Offsets := graphView.Level0Offsets()
	level0Links := graphView.Level0Neighbors()
	upperNodeOffsets := graphView.UpperNodeOffsets()
	upperLinkOffsets := graphView.UpperLinkOffsets()
	upperLinks := graphView.UpperNeighbors()
	graphStats := GraphStatsReport{
		NodeCount:   levels.Len(),
		VectorCount: levels.Len(),
		MaxLevel:    -1,
	}
	entry, hasEntry := graphView.Entry()
	if levels.Len() > 0 {
		graphStats.MaxLevel = int(levels.At(int(entry)))
		graphStats.LevelNodeCounts = make([]int, graphStats.MaxLevel+1)
		graphStats.LevelLinkCounts = make([]int, graphStats.MaxLevel+1)
	}
	levelPlacements := 0
	for node := range levels.Len() {
		maxLevel := levels.At(node)
		levelPlacements += int(maxLevel)
		for level := 0; level <= int(maxLevel); level++ {
			graphStats.LevelNodeCounts[level]++
			if level == 0 {
				degree := int(level0Offsets.At(node+1) - level0Offsets.At(node))
				graphStats.LevelLinkCounts[level] += degree
				if degree == 0 {
					graphStats.ZeroDegreeNodes++
				}
				continue
			}
			placement := upperNodeOffsets.At(node) + uint32(level-1)
			graphStats.LevelLinkCounts[level] += int(upperLinkOffsets.At(int(placement)+1) - upperLinkOffsets.At(int(placement)))
		}
	}
	if hasEntry {
		visited := make([]bool, levels.Len())
		queue := []uint32{entry}
		visited[entry] = true
		for len(queue) > 0 {
			node := queue[0]
			queue = queue[1:]
			graphStats.ReachableNodes++
			start := level0Offsets.At(int(node))
			end := level0Offsets.At(int(node) + 1)
			for position := start; position < end; position++ {
				neighbor := level0Links.At(int(position))
				if !visited[neighbor] {
					visited[neighbor] = true
					queue = append(queue, neighbor)
				}
			}
		}
	}
	graphStats.UnreachableNodes = graphStats.NodeCount - graphStats.ReachableNodes

	vectorBytes := uint64(index.Len()) * uint64(index.Dimensions()) * 4
	nodeBytes := uint64(levels.Len())
	offsetBytes := uint64(level0Offsets.Len()+upperNodeOffsets.Len()+upperLinkOffsets.Len()) * 4
	linkBytes := uint64(level0Links.Len()+upperLinks.Len()) * 4
	storage := StorageStatsReport{
		VectorRows:        index.Len(),
		GraphNodes:        index.Len(),
		LevelPlacements:   levelPlacements,
		DirectedLinks:     level0Links.Len() + upperLinks.Len(),
		VectorBytes:       vectorBytes,
		NodeMetadataBytes: nodeBytes,
		OffsetBytes:       offsetBytes,
		LinkBytes:         linkBytes,
		TotalBytes:        vectorBytes + nodeBytes + offsetBytes + linkBytes,
	}
	return build, graphStats, storage
}
