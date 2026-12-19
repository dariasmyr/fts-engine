package encoding

import (
	"errors"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/chunk"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
)

func TestPipelineContractCreationAndRestore(t *testing.T) {
	cfg, err := (index.Config{
		Dimensions: 2,
		Operational: index.OperationalLimits{
			Capacity:  index.CapacityLimits{MaxLiveVectors: 100},
			Ingestion: index.IngestionLimits{MaxChunksPerDocument: 2},
			Search:    index.SearchLimits{MaxResults: 2, MaxCandidateChunks: 10, MaxChunksPerResult: 1, MaxQueryChunks: 3},
		},
	}).NormalizeForNew()
	if err != nil {
		t.Fatal(err)
	}
	input := PipelineContract{
		Model:    embedding.Model{ID: "model", Revision: "v1", Dimensions: 2, ContextTokens: 16},
		Chunking: chunk.Config{TargetBytes: 8, MaxBytes: 16, OverlapBytes: 2},
	}
	saved, err := input.NormalizeForNew(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if saved.EncodingBehaviorVersion != 1 || saved.Limits != (EncodingLimits{MaxFields: 16, MaxSourceBytes: 1 << 20, MaxEmbeddingBytes: 24}) {
		t.Fatalf("unexpected defaults: %+v", saved)
	}
	if err := saved.ValidateCanonical(cfg); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		change func(*PipelineContract)
		newErr error
	}{
		{"missing version", func(p *PipelineContract) { p.EncodingBehaviorVersion = 0 }, nil},
		{"missing limits", func(p *PipelineContract) { p.Limits = EncodingLimits{} }, nil},
		{"unknown version", func(p *PipelineContract) { p.EncodingBehaviorVersion++ }, ErrUnsupportedEncodingBehavior},
		{"wrong dimensions", func(p *PipelineContract) { p.Model.Dimensions++ }, ErrInvalidConfig},
		{"missing revision", func(p *PipelineContract) { p.Model.Revision = "" }, ErrInvalidConfig},
		{"short embedding budget", func(p *PipelineContract) { p.Limits.MaxEmbeddingBytes = 7 }, ErrInvalidConfig},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := saved
			tc.change(&p)
			if err := p.ValidateCanonical(cfg); !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("ValidateCanonical: %v, want ErrInvalidConfig", err)
			}
			got, err := p.NormalizeForNew(cfg)
			if !errors.Is(err, tc.newErr) || (err == nil && got != saved) {
				t.Fatalf("NormalizeForNew: %+v, %v; want error %v", got, err, tc.newErr)
			}
		})
	}
}
