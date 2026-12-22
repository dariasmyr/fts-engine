//go:build integration

package ollama

import (
	"os"
	"testing"
)

func TestIntegrationEmbed(t *testing.T) {
	baseURL := os.Getenv("OLLAMA_URL")
	model := os.Getenv("OLLAMA_MODEL")
	if model == "" {
		t.Skip("set OLLAMA_MODEL")
	}
	client, err := New(t.Context(), Config{
		BaseURL: baseURL, Model: model,
	})
	if err != nil {
		t.Fatal(err)
	}
	if client.Model().ContextTokens <= 0 {
		t.Fatal("missing model context window")
	}
	dimensions := client.Model().Dimensions
	t.Logf("%s: dimensions=%d, context=%d tokens", model, dimensions, client.Model().ContextTokens)
	vectors, err := client.Embed(t.Context(), []string{"semantic search integration test"})
	if err != nil {
		t.Fatal(err)
	}
	if len(vectors) != 1 {
		t.Fatalf("got %d vectors, want 1", len(vectors))
	}
	if dimensions <= 0 || len(vectors[0]) != dimensions {
		t.Fatalf("got %d dimensions, want %d", len(vectors[0]), dimensions)
	}
}
