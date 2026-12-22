// Command semantic-dataset embeds Wikipedia texts and queries and computes exact document neighbors.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/dariasmyr/fts-engine/integrations/ollama"
	"github.com/dariasmyr/fts-engine/v2/benchmarks/internal/semanticbench"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
)

func main() {
	dir := flag.String("dataset", "", "new dataset directory")
	wiki := flag.String("wiki", "", "Wikipedia abstracts XML dump (.xml.gz)")
	queries := flag.String("queries", "", "UTF-8 text file with one query per line")
	limit := flag.Int("limit", 0, "number of documents to embed (0 = all)")
	var config ollama.Config
	flag.StringVar(&config.BaseURL, "ollama", "http://localhost:11434", "Ollama base URL")
	flag.StringVar(&config.Model, "model", "nomic-embed-text:latest", "embedding model")
	flag.IntVar(&config.Dimensions, "dimensions", 0, "expected dimensions (0: discover)")
	applyPrefixes := semanticbench.PrefixFlags(flag.CommandLine, &config.Model, &config.DocumentPrefix, &config.QueryPrefix)
	depth := flag.Int("depth", 100, "number of exact nearest documents per query")
	flag.Parse()
	applyPrefixes()
	if *dir == "" || *wiki == "" || *queries == "" || *depth < 1 || flag.NArg() != 0 ||
		*limit < 0 || (*limit > 0 && *limit < *depth) {
		flag.Usage()
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	newClient := func(ctx context.Context) (embedding.Client, error) {
		return ollama.New(ctx, config)
	}
	hash, err := semanticbench.GenerateDataset(ctx, newClient, *wiki, *queries, *dir, *limit, *depth)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println(hash)
}
