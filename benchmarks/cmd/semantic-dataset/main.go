// Command semantic-dataset embeds Wikipedia texts and queries and computes exact document neighbors.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/dariasmyr/fts-engine/v2/benchmarks/internal/llamaflags"
	"github.com/dariasmyr/fts-engine/v2/benchmarks/internal/semanticbench"
)

func main() {
	dir := flag.String("dataset", "", "new dataset directory")
	wiki := flag.String("wiki", "", "Wikipedia abstracts XML dump (.xml.gz)")
	queries := flag.String("queries", "", "UTF-8 text file with one query per line")
	limit := flag.Int("limit", 0, "number of documents to embed (0 = all)")
	newClient := llamaflags.Register(flag.CommandLine)
	depth := flag.Int("depth", 100, "number of exact nearest documents per query")
	flag.Parse()
	if *dir == "" || *wiki == "" || *queries == "" || *depth < 1 || flag.NArg() != 0 ||
		*limit < 0 || (*limit > 0 && *limit < *depth) {
		flag.Usage()
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	hash, err := semanticbench.GenerateDataset(ctx, newClient, *wiki, *queries, *dir, *limit, *depth)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println(hash)
}
