package service

import (
	"errors"
	"strings"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/chunk"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

func TestDefaultConfigReturnsEffectiveConfig(t *testing.T) {
	client, _ := modelServiceTestClient(t, 512)
	config, err := DefaultConfig(client.Model())
	if err != nil {
		t.Fatal(err)
	}
	if err := config.Validate(); err != nil {
		t.Fatalf("Validate() error = %v", err)
	}
	wantChunking := chunk.Config{TargetBytes: 384, MaxBytes: 512, OverlapBytes: 64}
	if config.Index.Dimensions != client.Model().Dimensions ||
		config.Pipeline.Chunking != wantChunking ||
		config.Pipeline.EncodingBehaviorVersion != index.CurrentEncodingBehaviorVersion {
		t.Fatalf("default config index/chunking = %+v/%+v", config.Index, config.Pipeline.Chunking)
	}
	if config.Index.Operational.Capacity.MaxStaleVectors != defaultMaxLiveVectors || config.Index.Operational.Capacity.MaxSegments != 16 {
		t.Fatalf("default normalized limits = %+v", config.Index.Operational.Capacity)
	}
	if config.Index.Operational.Search.MaxQueryChunks != defaultMaxChunksPerDocument ||
		config.Index.Operational.Search.MaxEfSearch != defaultMaxChunkCandidates ||
		config.Index.Operational.Search.MaxVisitLimit != defaultMaxLiveVectors {
		t.Fatalf("default search policy = %+v", config.Index.Operational.Search)
	}
	if config.Pipeline.Limits != (index.EncodingLimits{
		MaxFields: 16, MaxSourceBytes: 1 << 20,
		MaxEmbeddingBytes: uint64(defaultMaxChunksPerDocument * client.Model().Dimensions * 4),
	}) {
		t.Fatalf("default encoding limits = %+v", config.Pipeline.Limits)
	}
}

func TestConfigPreservesPersistenceLimitDetails(t *testing.T) {
	client, _ := modelServiceTestClient(t, 512)
	cfg := defaultModelConfig(t, client)
	cfg.Persistence = &PersistenceConfig{
		Path: t.TempDir(), Limits: index.Limits{MaxLoadBytes: 512, MaxFileBytes: 1024},
	}
	err := cfg.Validate()
	if errors.Is(err, ErrInvalidConfig) || !errors.Is(err, index.ErrLimitExceeded) ||
		!strings.Contains(err.Error(), "MaxLoadBytes=512") || !strings.Contains(err.Error(), "MaxFileBytes=1024") {
		t.Fatalf("Validate() lost persistence limit details: %v", err)
	}
}

func TestConfigRejectsUnsupportedEncodingBehavior(t *testing.T) {
	t.Parallel()

	client, _ := modelServiceTestClient(t, 512)
	config, err := DefaultConfig(client.Model())
	if err != nil {
		t.Fatal(err)
	}
	config.Pipeline.EncodingBehaviorVersion++
	if err := config.Validate(); !errors.Is(err, index.ErrUnsupportedEncodingBehavior) {
		t.Fatalf("Validate() error = %v, want index.ErrUnsupportedEncodingBehavior", err)
	}
}

func TestConfigPreservesPipelineCause(t *testing.T) {
	client, _ := modelServiceTestClient(t, 512)
	cfg := defaultModelConfig(t, client)
	cfg.Pipeline.Model.Revision = ""
	err := cfg.Validate()
	if !errors.Is(err, index.ErrInvalidConfig) || !errors.Is(err, embedding.ErrInvalidModel) ||
		!strings.Contains(err.Error(), "Revision") {
		t.Fatalf("missing model revision: %v", err)
	}

	cfg.Pipeline.Model = client.Model()
	cfg.Pipeline.Chunking = chunk.Config{TargetBytes: 10, MaxBytes: 12, OverlapBytes: 10}
	_, err = New(t.Context(), client, cfg)
	if !errors.Is(err, index.ErrInvalidConfig) || !errors.Is(err, chunk.ErrInvalidSplitConfig) ||
		strings.Count(err.Error(), "OverlapBytes=10") != 1 {
		t.Fatalf("invalid overlap: %v", err)
	}
}

func TestConfigDelegatesHNSWValidation(t *testing.T) {
	client, _ := modelServiceTestClient(t, 512)
	config, err := DefaultConfig(client.Model())
	if err != nil {
		t.Fatal(err)
	}
	config.Index.Build.MaxNeighbors = 1025
	config.Index.Build.EfConstruction = 1025
	err = config.Validate()
	if !errors.Is(err, index.ErrInvalidConfig) || !errors.Is(err, hnsw.ErrInvalidConfig) || errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Validate() lost the index or HNSW category: %v", err)
	}
	if strings.Contains(err.Error(), index.ErrInvalidConfig.Error()) || !strings.Contains(err.Error(), "MaxNeighbors=1025") {
		t.Fatalf("expected one diagnosis with the rejected setting: %v", err)
	}
}
