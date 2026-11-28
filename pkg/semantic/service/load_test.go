package service

import (
	"errors"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
)

func TestRestoreBindsExactIndexAndPipeline(t *testing.T) {
	client, _ := modelServiceTestClient(t, 512)
	config := defaultModelConfig(t, client)
	original, err := New(client, config)
	if err != nil {
		t.Fatal(err)
	}

	restored, err := Restore(original.index, client, config.Pipeline)
	if err != nil {
		t.Fatal(err)
	}
	if restored.index != original.index {
		t.Fatal("Restore() replaced the index")
	}
	got, ok := restored.Config()
	if !ok || got != config {
		t.Fatalf("Config() = %+v, %v; want %+v, true", got, ok, config)
	}
}

func TestRestoreRejectsInvalidState(t *testing.T) {
	client, _ := modelServiceTestClient(t, 512)
	config := defaultModelConfig(t, client)
	original, err := New(client, config)
	if err != nil {
		t.Fatal(err)
	}

	mismatch := config.Pipeline
	mismatch.Model = embedding.Model{}
	nonCanonical := config.Pipeline
	nonCanonical.Operational.Encoding = EncodingLimits{}

	tests := []struct {
		name     string
		indexNil bool
		client   embedding.Client
		pipeline PipelineConfig
	}{
		{name: "nil index", indexNil: true, client: client, pipeline: config.Pipeline},
		{name: "nil client", pipeline: config.Pipeline},
		{name: "model mismatch", client: client, pipeline: mismatch},
		{name: "non-canonical pipeline", client: client, pipeline: nonCanonical},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			index := original.index
			if tt.indexNil {
				index = nil
			}
			if _, err := Restore(index, tt.client, tt.pipeline); !errors.Is(err, ErrModelServiceUnavailable) {
				t.Fatalf("Restore() error = %v, want ErrModelServiceUnavailable", err)
			}
		})
	}
}
