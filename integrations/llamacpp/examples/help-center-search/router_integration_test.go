//go:build integration

package main

import (
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/tryemys/emys/v2/integrations/llamacpp"
)

func TestRouterIndexCompatibility(t *testing.T) {
	base := os.Getenv("LLAMA_ROUTER_URL")
	if base == "" {
		t.Skip("set LLAMA_ROUTER_URL to the router in docs/router-research.md")
	}
	shared := &http.Client{Timeout: 90 * time.Second}
	defer shared.CloseIdleConnections()
	bge, err := llamacpp.New(t.Context(), llamacpp.Config{
		BaseURL: base, HTTPClient: shared, Model: "bge-m3", Revision: "test-bge",
		Dimensions: 1024, ContextTokens: 2048,
	})
	if err != nil {
		t.Fatal(err)
	}
	bgePath := createHelpIndex(t, bge)
	nomic, err := llamacpp.New(t.Context(), llamacpp.Config{
		BaseURL: base, HTTPClient: shared, Model: "nomic-embed-text", Revision: "test-nomic",
		Dimensions: 768, ContextTokens: 2048,
		DocumentPrefix: "search_document: ", QueryPrefix: "search_query: ",
	})
	if err != nil {
		t.Fatal(err)
	}
	nomicPath := createHelpIndex(t, nomic)
	checkHelpIndex(t, bgePath, bge, nomic)
	checkHelpIndex(t, nomicPath, nomic, bge)
}
