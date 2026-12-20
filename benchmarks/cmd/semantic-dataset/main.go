// Command semantic-dataset embeds Wikipedia texts and queries and computes exact document neighbors.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/dariasmyr/fts-engine/v2/benchmarks/internal/semanticbench"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding/ollama"
)

func main() {
	dir := flag.String("dataset", "", "new dataset directory")
	wiki := flag.String("wiki", "", "Wikipedia abstracts XML dump (.xml.gz)")
	queries := flag.String("queries", "", "UTF-8 text file with one query per line")
	limit := flag.Int("limit", 0, "number of documents to embed (0 = all)")
	var config ollama.Config
	flag.StringVar(&config.BaseURL, "ollama", "http://localhost:11434", "Ollama base URL")
	flag.StringVar(&config.Model, "model", "nomic-embed-text:latest", "embedding model")
	flag.IntVar(&config.Dimensions, "dimensions", 768, "expected model dimensions")
	flag.IntVar(&config.ContextTokens, "context-tokens", 2048, "expected model context window")
	flag.StringVar(&config.DocumentPrefix, "document-prefix", "search_document: ", "document embedding prefix")
	flag.StringVar(&config.QueryPrefix, "query-prefix", "search_query: ", "query embedding prefix")
	depth := flag.Int("depth", 100, "number of exact nearest documents per query")
	flag.Parse()
	if *dir == "" || *wiki == "" || *queries == "" || *depth < 1 || flag.NArg() != 0 ||
		*limit < 0 || (*limit > 0 && *limit < *depth) {
		flag.Usage()
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	hash, err := semanticbench.GenerateDataset(ctx, config, *wiki, *queries, *dir, *limit, *depth)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println(hash)
}
