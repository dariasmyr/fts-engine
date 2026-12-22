// Command semantic-prepare builds a reusable semantic index from a dataset.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/dariasmyr/fts-engine/v2/benchmarks/internal/semanticbench"
)

func main() {
	dataset := flag.String("dataset", "", "source dataset directory")
	out := flag.String("out", "", "new artifact directory")
	opts := semanticbench.BuildFlags(flag.CommandLine)
	flag.Parse()
	if *dataset == "" || *out == "" || flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := semanticbench.Prepare(ctx, *dataset, *out, *opts)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println(*out)
}
