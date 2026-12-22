package config

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestRetiredExperimentOptions(t *testing.T) {
	for _, field := range []string{"mode.type", "semantic.compaction.profile_path"} {
		cfg := defaultConfig()
		if field == "mode.type" {
			cfg.Mode.Type = "experiment"
		} else {
			cfg.Semantic.Compaction.ProfilePath = "profiles"
		}
		err := validateConfig(&cfg)
		if err == nil || !strings.Contains(err.Error(), "semantic-live") {
			t.Fatalf("%s: expected migration instructions, got %v", field, err)
		}
	}
}

func TestLoadReadsQueryTypeWeights(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	data := []byte(`fts:
  scorer: bm25
  rank_profile:
    name: query-types
    query_type_weights:
      term: 1.5
      prefix: 0.5
      phrase: 1.7
      near_phrase: 2.0
`)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	cfg, _, err := Load(path)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	want := QueryTypeWeightsConfig{Term: 1.5, Prefix: 0.5, Phrase: 1.7, NearPhrase: 2}
	if got := cfg.FTS.RankProfile.QueryTypeWeights; got != want {
		t.Fatalf("QueryTypeWeights = %+v, want %+v", got, want)
	}
}

func TestLoadReadsSemanticSearchConfig(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "config.yaml")
	data := []byte(`semantic:
  llama_url: http://127.0.0.1:8080
  persistence:
    quantize: true
  build:
    max_neighbors: 24
    ef_construction: 160
  search:
    ef_search: 12
`)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	cfg, _, err := Load(path)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	want := SemanticSearchConfig{EfSearch: 12}
	if !cfg.Semantic.Persistence.Quantize {
		t.Fatal("expected quantization to be enabled from YAML")
	}
	if cfg.Semantic.Build != (SemanticBuildConfig{MaxNeighbors: 24, EfConstruction: 160}) {
		t.Fatalf("unexpected semantic build settings: %+v", cfg.Semantic.Build)
	}
	if cfg.Semantic.Search != want {
		t.Fatalf("Semantic.Search = %+v, want %+v", cfg.Semantic.Search, want)
	}
}

func TestLoadReadsMaxDocuments(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("max_documents: 25000\n"), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	cfg, _, err := Load(path)
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.MaxDocuments != 25_000 {
		t.Fatalf("MaxDocuments = %d, want 25000", cfg.MaxDocuments)
	}
}

func TestSemanticHNSWProfiles(t *testing.T) {
	for file, ef := range map[string]int{
		"config_local_example.yaml": 96,
		"config_high_recall.yaml":   200,
		"config_advanced.yaml":      96,
	} {
		t.Run(file, func(t *testing.T) {
			path := filepath.Join("..", "..", "config", file)
			cfg, source, err := Load(path)
			if err != nil {
				t.Fatal(err)
			}
			wantBuild := SemanticBuildConfig{MaxNeighbors: 16, EfConstruction: 128}
			wantSearch := SemanticSearchConfig{EfSearch: ef}
			if source != path || !cfg.Semantic.Enabled || cfg.Semantic.Build != wantBuild || cfg.Semantic.Search != wantSearch {
				t.Fatalf("profile %s: source=%s build=%+v search=%+v", file, source, cfg.Semantic.Build, cfg.Semantic.Search)
			}
			if cfg.Semantic.EmbedBatch != 32 || cfg.Semantic.DocumentPrefix != "" || cfg.Semantic.QueryPrefix != "" {
				t.Fatalf("%s: expected batches of 32 without prefixes", file)
			}
			if file != "config_advanced.yaml" {
				if cfg.DocumentsPath != filepath.Join("data", "cities-bge", "documents.jsonl") ||
					cfg.FTS.Persistence.Path != filepath.Join("data", "cities-bge", "fts") ||
					cfg.Semantic.Persistence.Path != filepath.Join("data", "cities-bge", "semantic") {
					t.Fatalf("unexpected output paths for %s", file)
				}
				if _, err := os.Stat(filepath.Join("..", "..", cfg.DumpPath)); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestLoadRejectsAmbiguousConfig(t *testing.T) {
	for _, data := range []string{
		"semantic:\n  context_tokens: -1",
		"semantic:\n  dimensions: -1",
		"semantic:\n  embed_batch: -1",
		"semantic:\n  document_batch: -1",
		"data_dir: example\ndocuments_path: other",
		"semantic:\n  llama_urll: http://localhost:8080",
		"semantic:\n  embed_batch: 1025",
		"semantic:\n  chunking: {target_bytes: 50, max_bytes: 40}",
		"max_documents: 10\n---\nmax_documents: 11",
	} {
		path := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		if _, _, err := Load(path); err == nil {
			t.Errorf("accepted %s", data)
		}
	}
}

func TestValidateConfigAppliesFallbacksFromDefaultConfig(t *testing.T) {
	cfg := defaultConfig()
	cfg.Env = ""
	cfg.DumpPath = ""
	cfg.FTS.Index = ""
	cfg.FTS.KeyGen = ""
	cfg.FTS.Scorer = ""
	cfg.FTS.Filter = ""
	cfg.FTS.Persistence.Format = ""
	cfg.FTS.Persistence.Access = ""
	cfg.FTS.Persistence.Path = ""
	cfg.FTS.Persistence.BufferSize = 0
	cfg.FTS.Persistence.FlushThreshold = 0
	cfg.FTS.Pipeline.Preset = ""
	cfg.FTS.Pipeline.MinLength = 0
	cfg.Semantic.Workers = 0
	cfg.Semantic.CheckpointDocuments = 0
	cfg.Semantic.MaxLiveVectors = 0
	cfg.Semantic.Build = SemanticBuildConfig{}
	cfg.Semantic.Search = SemanticSearchConfig{}
	cfg.Semantic.EmbedBatch = 0
	cfg.Semantic.Persistence.Path = ""
	cfg.Semantic.Persistence.MaxFileBytes = 0
	cfg.Semantic.Persistence.MaxLoadBytes = 0
	cfg.Mode.Type = ""

	if err := validateConfig(&cfg); err != nil {
		t.Fatalf("validateConfig() error = %v", err)
	}

	if !reflect.DeepEqual(cfg, defaultConfig()) {
		t.Fatalf("validateConfig() defaults mismatch\n got: %+v\nwant: %+v", cfg, defaultConfig())
	}
}

func TestValidateConfigAllowsFlatObservability(t *testing.T) {
	cfg := defaultConfig()
	cfg.FTS.Index = "flat"
	cfg.FTS.Pipeline.Preset = "observability"

	if err := validateConfig(&cfg); err != nil {
		t.Fatalf("validateConfig() error = %v", err)
	}
}

func TestValidateConfigRejectsNegativeMaxDocuments(t *testing.T) {
	t.Parallel()

	cfg := defaultConfig()
	cfg.MaxDocuments = -1

	err := validateConfig(&cfg)
	if err == nil || !strings.Contains(err.Error(), "max_documents must be >= 0") {
		t.Fatalf("validateConfig() error = %v, want max_documents error", err)
	}
}

func TestValidateConfigRejectsUnknownPipelinePreset(t *testing.T) {
	cfg := defaultConfig()
	cfg.FTS.Pipeline.Preset = "unknown"

	err := validateConfig(&cfg)
	if err == nil || !strings.Contains(err.Error(), "unknown pipeline preset") {
		t.Fatalf("validateConfig() error = %v, want pipeline preset error", err)
	}
}

func TestValidateConfigRejectsSnapshotMmap(t *testing.T) {
	cfg := defaultConfig()
	cfg.FTS.Persistence.Format = "snapshot"
	cfg.FTS.Persistence.Access = "mmap"

	err := validateConfig(&cfg)
	if err == nil {
		t.Fatal("validateConfig() error = nil, want error for snapshot+mmap")
	}
	if !strings.Contains(err.Error(), "snapshot persistence supports only file access") {
		t.Fatalf("validateConfig() error = %q, want snapshot persistence error", err)
	}
}

func TestValidateConfigAllowsSegmentMmap(t *testing.T) {
	cfg := defaultConfig()
	cfg.FTS.Persistence.Format = "segment"
	cfg.FTS.Persistence.Access = "mmap"

	if err := validateConfig(&cfg); err != nil {
		t.Fatalf("validateConfig() error = %v", err)
	}

	if got, want := cfg.FTS.Persistence.Format, "segment"; got != want {
		t.Fatalf("Persistence.Format = %q, want %q", got, want)
	}
	if got, want := cfg.FTS.Persistence.Access, "mmap"; got != want {
		t.Fatalf("Persistence.Access = %q, want %q", got, want)
	}
}

func TestConfigStructsDoNotUseEnvDefaults(t *testing.T) {
	for _, typ := range []reflect.Type{
		reflect.TypeOf(Config{}),
		reflect.TypeOf(FTSConfig{}),
		reflect.TypeOf(RankProfileConfig{}),
		reflect.TypeOf(QueryTypeWeightsConfig{}),
		reflect.TypeOf(CompactionConfig{}),
		reflect.TypeOf(PersistenceConfig{}),
		reflect.TypeOf(BloomConfig{}),
		reflect.TypeOf(CuckooConfig{}),
		reflect.TypeOf(RibbonConfig{}),
		reflect.TypeOf(ModeConfig{}),
		reflect.TypeOf(PipelineConfig{}),
		reflect.TypeOf(SemanticConfig{}),
		reflect.TypeOf(SemanticSearchConfig{}),
		reflect.TypeOf(SemanticPersistenceConfig{}),
		reflect.TypeOf(SemanticCompactionConfig{}),
	} {
		for i := 0; i < typ.NumField(); i++ {
			field := typ.Field(i)
			if tag := field.Tag.Get("env-default"); tag != "" {
				t.Fatalf("field %s.%s still uses env-default tag %q", typ.Name(), field.Name, tag)
			}
		}
	}
}

func TestValidateConfigAllowsSemanticCompaction(t *testing.T) {
	cfg := defaultConfig()
	cfg.Semantic.Enabled = true
	cfg.Semantic.Compaction = SemanticCompactionConfig{
		Enabled: true,
		Prune:   true,
	}

	if err := validateConfig(&cfg); err != nil {
		t.Fatalf("validateConfig() error = %v", err)
	}
}

func TestValidateCompactionModeAndThresholds(t *testing.T) {
	for _, c := range []SemanticCompactionConfig{{Mode: "other"}, {Mode: "policy", MergeSegmentThreshold: 1}, {Mode: "policy", StaleRowThreshold: -1}, {Mode: "policy", MaxRebuildRows: -1}, {Mode: "full", MergeSegmentThreshold: 2}, {RetainGenerations: -1}} {
		cfg := defaultConfig()
		cfg.Semantic.Compaction = c
		if validateConfig(&cfg) == nil {
			t.Fatalf("accepted %+v", c)
		}
	}
}

func TestValidateConfigRejectsSemanticPersistenceOpenLimitBelowFileLimit(t *testing.T) {
	cfg := defaultConfig()
	cfg.Semantic.Persistence.MaxFileBytes = 2 << 30
	cfg.Semantic.Persistence.MaxLoadBytes = 1 << 30

	err := validateConfig(&cfg)
	if err == nil || !strings.Contains(err.Error(), "max_load_bytes must be at least max_file_bytes") {
		t.Fatalf("validateConfig() error = %v, want semantic persistence limit error", err)
	}
}

func TestValidateConfigRejectsUnsafeSemanticCompaction(t *testing.T) {
	tests := []struct {
		name        string
		configure   func(*Config)
		wantErrPart string
	}{
		{
			name: "without persistence",
			configure: func(cfg *Config) {
				cfg.Semantic.Persistence.Enabled = false
			},
			wantErrPart: "requires persistence",
		},
		{
			name: "without durable writes",
			configure: func(cfg *Config) {
				cfg.Semantic.Persistence.SaveOnBuild = false
			},
			wantErrPart: "save_on_build",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := defaultConfig()
			cfg.Semantic.Enabled = true
			cfg.Semantic.Compaction = SemanticCompactionConfig{
				Enabled: true,
			}
			tt.configure(&cfg)

			err := validateConfig(&cfg)
			if err == nil || !strings.Contains(err.Error(), tt.wantErrPart) {
				t.Fatalf("validateConfig() error = %v, want %q", err, tt.wantErrPart)
			}
		})
	}
}

func TestValidateConfigAllowsRankProfileWithScorer(t *testing.T) {
	cfg := defaultConfig()
	cfg.FTS.Scorer = "bm25"
	cfg.FTS.RankProfile = RankProfileConfig{FieldWeights: map[string]float64{"title": 1.5}}

	if err := validateConfig(&cfg); err != nil {
		t.Fatalf("validateConfig() error = %v", err)
	}
	if cfg.FTS.RankProfile.Name != "demo" {
		t.Fatalf("RankProfile.Name = %q, want demo", cfg.FTS.RankProfile.Name)
	}
}

func TestValidateConfigAllowsQueryTypeWeightsWithoutFieldWeights(t *testing.T) {
	cfg := defaultConfig()
	cfg.FTS.Scorer = "bm25"
	cfg.FTS.RankProfile = RankProfileConfig{
		QueryTypeWeights: QueryTypeWeightsConfig{Phrase: 1.7},
	}

	if err := validateConfig(&cfg); err != nil {
		t.Fatalf("validateConfig() error = %v", err)
	}
	if cfg.FTS.RankProfile.Name != "demo" {
		t.Fatalf("RankProfile.Name = %q, want demo", cfg.FTS.RankProfile.Name)
	}
}

func TestValidateConfigRejectsRankProfileWithoutScorer(t *testing.T) {
	cfg := defaultConfig()
	cfg.FTS.Scorer = "none"
	cfg.FTS.RankProfile = RankProfileConfig{FieldWeights: map[string]float64{"title": 1.5}}

	err := validateConfig(&cfg)
	if err == nil {
		t.Fatal("validateConfig() error = nil, want rank_profile scorer error")
	}
	if !strings.Contains(err.Error(), "rank_profile requires") {
		t.Fatalf("validateConfig() error = %q, want rank_profile error", err)
	}
}

func TestValidateConfigRejectsQueryTypeWeightsWithoutScorer(t *testing.T) {
	cfg := defaultConfig()
	cfg.FTS.Scorer = "none"
	cfg.FTS.RankProfile = RankProfileConfig{
		QueryTypeWeights: QueryTypeWeightsConfig{Term: 1.5},
	}

	err := validateConfig(&cfg)
	if err == nil || !strings.Contains(err.Error(), "rank_profile requires") {
		t.Fatalf("validateConfig() error = %v, want rank_profile scorer error", err)
	}
}

func TestValidateConfigRejectsInvalidRankProfileWeight(t *testing.T) {
	cfg := defaultConfig()
	cfg.FTS.Scorer = "bm25"
	cfg.FTS.RankProfile = RankProfileConfig{FieldWeights: map[string]float64{"title": -1}}

	err := validateConfig(&cfg)
	if err == nil {
		t.Fatal("validateConfig() error = nil, want invalid weight error")
	}
	if !strings.Contains(err.Error(), "invalid weight") {
		t.Fatalf("validateConfig() error = %q, want invalid weight error", err)
	}
}

func TestValidateConfigRejectsUnsupportedRankProfileField(t *testing.T) {
	cfg := defaultConfig()
	cfg.FTS.Scorer = "bm25"
	cfg.FTS.RankProfile = RankProfileConfig{FieldWeights: map[string]float64{"body": 1}}

	err := validateConfig(&cfg)
	if err == nil || !strings.Contains(err.Error(), `unsupported field "body"`) {
		t.Fatalf("validateConfig() error = %v, want unsupported field error", err)
	}
}

func TestValidateConfigRejectsInvalidQueryTypeWeight(t *testing.T) {
	cfg := defaultConfig()
	cfg.FTS.Scorer = "bm25"
	cfg.FTS.RankProfile = RankProfileConfig{
		QueryTypeWeights: QueryTypeWeightsConfig{Prefix: -1},
	}

	err := validateConfig(&cfg)
	if err == nil || !strings.Contains(err.Error(), `query type "prefix" has invalid weight`) {
		t.Fatalf("validateConfig() error = %v, want invalid query type weight error", err)
	}
}
