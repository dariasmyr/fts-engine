// Command bench captures sequential, offline search benchmarks from the engine.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

type benchmark struct {
	name, pkg, pattern string
}

func selectBenchmarks(suite string) ([]benchmark, error) {
	var jobs []benchmark
	groups := strings.Split(suite, ",")
	for _, group := range groups {
		switch group {
		case "lexical", "semantic", "vector":
		case "all":
			if suite != "all" {
				return nil, errors.New("use -suite=all on its own")
			}
		default:
			return nil, fmt.Errorf("unknown benchmark suite %q", group)
		}
	}
	if suite == "all" || slices.Contains(groups, "lexical") {
		jobs = append(jobs,
			benchmark{"service-e2e", "./pkg/fts", "^BenchmarkServiceCandidateSelectivity$"},
			benchmark{"service-prepared", "./pkg/fts", "^BenchmarkServicePreparedCandidateSelectivity$"},
			benchmark{"candidate-preparation", "./pkg/fts", "^BenchmarkCandidateSetPreparation$"},
			benchmark{"direct-and", "./pkg/fts", "^BenchmarkBooleanAndPostingIntersect$"},
		)
		for _, size := range []string{"4", "100", "1000", "5000"} {
			jobs = append(jobs, benchmark{"ftse-fpr1-" + size, "./pkg/presence",
				"^BenchmarkCandidateMatrix$/^postings=10000$/^candidates=" + size +
					"$/^terms=(1|2|5)$/^(ftse_reader_reused|ftse_reader_reopened|fpr1)$"})
		}
	}
	if suite == "all" || slices.Contains(groups, "semantic") {
		jobs = append(jobs,
			benchmark{"semantic-search", "./pkg/semantic/index", "^BenchmarkIndexSearch$"},
			benchmark{"semantic-grouping", "./pkg/semantic/index", "^BenchmarkMultiChunkGroupingSearch$"},
		)
	}
	if suite == "all" || slices.Contains(groups, "vector") {
		jobs = append(jobs,
			benchmark{"vector-access", "./pkg/vector/hnsw", "^BenchmarkSearchVectorAccess$"},
			benchmark{"vector-distance", "./pkg/vector/hnsw", "^BenchmarkSearchVectorDistanceProfile$"},
			benchmark{"vector-workspace", "./pkg/vector/hnsw", "^BenchmarkSearchWorkspacePool$"},
		)
	}
	return jobs, nil
}

func validBenchtime(s string) bool {
	if n, ok := strings.CutSuffix(s, "x"); ok {
		count, err := strconv.Atoi(n)
		return err == nil && count > 0
	}
	d, err := time.ParseDuration(s)
	return err == nil && d > 0
}

func main() {
	suite := flag.String("suite", "all", "lexical, semantic, vector, a comma-separated selection, or all")
	label := flag.String("label", "", "snapshot name (default: suite and UTC timestamp)")
	out := flag.String("out", "", "new output directory (default: build/bench/<label>)")
	count := flag.Int("count", 6, "repetitions per benchmark")
	benchtime := flag.String("benchtime", "200ms", "duration or iteration count per benchmark, e.g. 1s or 1x")
	flag.Parse()
	jobs, err := selectBenchmarks(*suite)
	if err != nil || flag.NArg() != 0 || *count < 1 || !validBenchtime(*benchtime) {
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
		} else {
			fmt.Fprintln(os.Stderr, "expected positive -count and -benchtime and no positional arguments")
		}
		flag.Usage()
		os.Exit(2)
	}
	now := time.Now().UTC()
	if *label == "" {
		*label = *suite + "-" + now.Format("20060102T150405Z")
	}
	if !filepath.IsLocal(*label) || filepath.Base(*label) != *label || *label == "." {
		fmt.Fprintln(os.Stderr, "-label must be a single directory name")
		os.Exit(2)
	}
	if *out == "" {
		*out = filepath.Join("build", "bench", *label)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	header := fmt.Sprintf("label: %s\ntimestamp: %s\nsuite: %s\nbenchtime: %s\ncount: %d\nsystem: %s/%s (%d CPUs)\n",
		*label, now.Format(time.RFC3339), *suite, *benchtime, *count, runtime.GOOS, runtime.GOARCH, runtime.NumCPU())
	err = run(ctx, *out, header, jobs, *benchtime, *count)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "bench:", err)
		os.Exit(1)
	}
	fmt.Println(*out)
}

// An unmatched -bench expression can return success without measuring anything.
var measurement = regexp.MustCompile(`(?m)^Benchmark\S+\s+[0-9]+\s+[0-9.]+\s+ns/op\b`)

func run(ctx context.Context, out, header string, jobs []benchmark, benchtime string, count int) error {
	var metadata strings.Builder
	metadata.WriteString(header)
	for _, field := range []struct {
		key, command string
		args         []string
	}{
		{"commit", "git", []string{"rev-parse", "HEAD"}},
		{"go", "go", []string{"version"}},
		{"working-tree", "git", []string{"status", "--short"}},
	} {
		data, err := exec.CommandContext(ctx, field.command, field.args...).Output()
		if err != nil {
			return fmt.Errorf("record %s: %w", field.key, err)
		}
		fmt.Fprintf(&metadata, "%s: %s\n", field.key, strings.TrimSpace(string(data)))
	}
	if err := os.MkdirAll(filepath.Dir(out), 0755); err != nil {
		return err
	}
	if err := os.Mkdir(out, 0755); err != nil {
		return fmt.Errorf("create new snapshot: %w", err)
	}
	for _, job := range jobs {
		args := []string{"test", job.pkg, "-run=^$", "-bench=" + job.pattern,
			"-benchmem", "-benchtime=" + benchtime, "-count=" + strconv.Itoa(count)}
		fmt.Fprintln(os.Stderr, "running", job.name)
		fmt.Fprintf(&metadata, "%s: go %s\n", job.name, strings.Join(args, " "))
		cmd := exec.CommandContext(ctx, "go", args...)
		cmd.Stderr = os.Stderr
		data, err := cmd.Output()
		if err != nil {
			return fmt.Errorf("%s: %w\n%s", job.name, err, data)
		}
		if !measurement.Match(data) {
			return fmt.Errorf("%s: no measurements for %s", job.name, job.pattern)
		}
		if err := os.WriteFile(filepath.Join(out, job.name+".txt"), data, 0644); err != nil {
			return err
		}
	}
	// A partial run has no environment.txt.
	return os.WriteFile(filepath.Join(out, "environment.txt"), []byte(metadata.String()), 0644)
}
