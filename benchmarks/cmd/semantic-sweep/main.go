// Command semantic-sweep compares llama-server slot counts with a frozen
// semantic-dataset export, using the same model inputs for each measurement.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/dariasmyr/fts-engine/integrations/llamacpp"
	"github.com/dariasmyr/fts-engine/v2/benchmarks/internal/semanticbench"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	var server serverOptions
	server.flags(flag.CommandLine)
	dir := flag.String("reference", "", "semantic-dataset directory")
	wiki := flag.String("wiki", "", "original Wikipedia abstracts XML dump (.xml.gz)")
	queries := flag.String("queries", "", "original queries file")
	workers := flag.Int("workers", 2, "concurrent requests")
	batch := flag.Int("embed-batch", 32, "texts per request")
	count := flag.Int("count", 3, "runs per slot count")
	flag.Parse()
	if *workers < 1 || *batch < 1 || *batch > 1024 || *count < 1 || flag.NArg() == 0 {
		return fmt.Errorf("provide positive workers, embed-batch (max 1024), count and trailing slot counts")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	alias, err := server.alias()
	if err != nil {
		return err
	}
	ref, err := semanticbench.LoadReference(ctx, *dir, *wiki, *queries)
	if err != nil {
		return err
	}
	for _, arg := range flag.Args() {
		slots, err := strconv.Atoi(arg)
		if err != nil {
			return err
		}
		if err := measure(ctx, server, alias, slots, *workers, *batch, *count, ref); err != nil {
			return fmt.Errorf("slots=%d: %w", slots, err)
		}
	}
	return nil
}

func measure(ctx context.Context, server serverOptions, alias string, slots, workers, batch, count int, ref *semanticbench.Reference) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	cmd, err := server.command(ctx, alias, slots)
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	done := make(chan error, 1)
	go func() {
		done <- cmd.Wait()
		close(done)
	}()
	defer func() {
		cancel()
		<-done
	}()
	docPrefix, queryPrefix := ref.Prefixes()
	cfg := llamacpp.Config{
		BaseURL:        fmt.Sprintf("http://127.0.0.1:%d", server.Port),
		DocumentPrefix: docPrefix, QueryPrefix: queryPrefix,
	}
	ready, stop := context.WithTimeout(ctx, 90*time.Second)
	defer stop()
	ticker := time.NewTicker(150 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ready.Done():
			return fmt.Errorf("waiting for llama-server: %w (%v)", ready.Err(), err)
		case exit := <-done:
			return fmt.Errorf("llama-server exited during startup: %v", exit)
		case <-ticker.C:
		}
		client, connectErr := llamacpp.New(ready, cfg)
		if connectErr != nil {
			err = connectErr
			continue
		}
		if client.Model().Revision != "sha256:"+alias[len(alias)-64:] {
			return fmt.Errorf("unexpected model on port %d", server.Port)
		}
		for i := 1; i <= count; i++ {
			result, err := ref.Compare(ctx, client, workers, batch)
			if err != nil {
				return err
			}
			if err := json.NewEncoder(os.Stdout).Encode(struct {
				Model                      string
				Slots, Workers, Batch, Run int
				semanticbench.Comparison
			}{alias, slots, workers, batch, i, result}); err != nil {
				return err
			}
		}
		return nil
	}
}
