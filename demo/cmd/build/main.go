// Command build creates or resumes a searchable corpus from Wikipedia Abstracts.
package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/dariasmyr/fts-engine/demo/internal/client"
	"github.com/dariasmyr/fts-engine/demo/internal/config"
)

func main() {
	path := flag.String("config", "", "demo YAML configuration")
	flag.Parse()
	if flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	cfg, _, err := config.Load(*path)
	if err == nil {
		err = client.Build(ctx, slog.Default(), cfg)
	}
	stop()
	if err != nil {
		slog.Error("build failed", "error", err)
		os.Exit(1)
	}
}
