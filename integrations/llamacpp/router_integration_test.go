//go:build integration

package llamacpp

import (
	"math"
	"net/http"
	"os"
	"testing"
	"time"
)

// Use the pinned files and preset in docs/router-research.md on a dedicated router.
func TestRouterRoundTrip(t *testing.T) {
	base := os.Getenv("LLAMA_ROUTER_URL")
	if base == "" {
		t.Skip("set LLAMA_ROUTER_URL to a running E0 router")
	}
	shared := &http.Client{Timeout: 90 * time.Second}
	defer shared.CloseIdleConnections()
	ctx := t.Context()
	a, err := New(ctx, Config{
		BaseURL: base, HTTPClient: shared, Model: "bge-m3", Dimensions: 1024, ContextTokens: 2048,
		Revision: "test-bge",
	})
	if err != nil {
		t.Fatal(err)
	}
	input := []string{"winter", "hot springs"}
	first, err := a.Embed(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	b, err := New(ctx, Config{
		BaseURL: base, HTTPClient: shared, Model: "nomic-embed-text", Dimensions: 768, ContextTokens: 2048,
		Revision:       "test-nomic",
		DocumentPrefix: "search_document: ", QueryPrefix: "search_query: ",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Embed(ctx, []string{b.Model().QueryPrefix + input[0], b.Model().DocumentPrefix + input[1]}); err != nil {
		t.Fatal(err)
	}
	again, err := a.Embed(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	for i, row := range first {
		var dot, xx, yy float64
		for j, v := range row {
			x, y := float64(v), float64(again[i][j])
			dot += x * y
			xx += x * x
			yy += y * y
		}
		cosine := dot / math.Sqrt(xx*yy)
		if math.IsNaN(cosine) || cosine < 0.9999 {
			t.Errorf("BGE row %d changed after switching models: cosine %g", i, cosine)
		}
		t.Logf("BGE row %d cosine %.8f", i, cosine)
	}
}
