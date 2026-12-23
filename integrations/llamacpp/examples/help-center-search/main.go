package main

import (
	"context"
	"fmt"

	"github.com/tryemys/emys/v2/integrations/llamacpp"
	"github.com/tryemys/emys/v2/pkg/document"
	"github.com/tryemys/emys/v2/pkg/semantic/service"
)

func main() {
	ctx := context.Background()
	client, err := llamacpp.New(ctx, llamacpp.Config{
		BaseURL:  "http://127.0.0.1:8080",
		Model:    "bge-m3",
		Revision: "example-v1", // This example rebuilds its in-memory index on every run.
	})
	must(err)

	config, err := service.DefaultConfig(client.Model())
	must(err)
	semanticService, err := service.New(ctx, client, config)
	must(err)

	// The help center owns the article text. Search returns IDs to look it up.
	articles := map[document.ID]string{
		"returns":  "Send unwanted merchandise back within 30 days for a refund.",
		"tracking": "Track your shipment using the carrier link in your dispatch email.",
		"billing":  "Download a copy of your invoice from the billing page.",
	}
	var docs []document.Document
	for _, id := range []document.ID{"returns", "tracking", "billing"} {
		docs = append(docs, document.Document{ID: id, Fields: map[string]document.FieldData{
			"body": {Text: articles[id]},
		}})
	}
	must(semanticService.AddDocuments(ctx, docs, 32))
	must(semanticService.Commit(ctx))

	query := "I changed my mind about my purchase. Can I get my money back?"
	fmt.Println("Customer:", query)
	result, err := semanticService.Search(ctx, query, service.SearchOptions{MaxResults: 2})
	must(err)
	for _, hit := range result.Hits {
		id := hit.BestChunk.DocID
		fmt.Printf("%s: %s (distance %.4f)\n", id, articles[id], hit.BestChunkDistance)
	}
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}
