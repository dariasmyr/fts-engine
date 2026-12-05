package main

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding/ollama"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
)

func main() {
	ctx := context.Background()
	baseURL := envOr("OLLAMA_URL", "http://localhost:11434")
	client, err := ollama.New(ctx, ollama.Config{
		BaseURL:        baseURL,
		Model:          envOr("OLLAMA_MODEL", "nomic-embed-text:latest"),
		Dimensions:     envIntOr("OLLAMA_DIMENSIONS", 768),
		ContextTokens:  envIntOr("OLLAMA_CONTEXT_TOKENS", 2048),
		DocumentPrefix: "search_document: ",
		QueryPrefix:    "search_query: ",
	})
	must(err)
	config, err := service.DefaultConfig(client.Model())
	must(err)
	semanticService, err := service.New(client, config)
	must(err)

	// The help center owns the article text. Search returns IDs to look it up.
	articles := map[document.ID]string{
		"returns": "Send unwanted merchandise back within 30 days for a refund.",
		"tracking": "Track your shipment using the carrier link in your dispatch email.",
		"billing": "Download a copy of your invoice from the billing page.",
	}
	for _, id := range []document.ID{"returns", "tracking", "billing"} {
		must(semanticService.AddDocument(ctx, document.Document{ID: id, Fields: map[string]document.FieldData{
			"body": {Text: articles[id]},
		}}))
	}
	must(semanticService.Commit(ctx, nil))

	query := "I changed my mind about my purchase. Can I get my money back?"
	fmt.Println("Customer:", query)
	result, err := semanticService.Search(ctx, query, 2, index.QueryConfig{})
	must(err)
	for _, hit := range result.Hits {
		fmt.Printf("%s: %s (distance %.4f)\n", hit.DocID, articles[hit.DocID], hit.Distance)
	}
}

func envOr(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func envIntOr(name string, fallback int) int {
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	must(err)
	return parsed
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}
