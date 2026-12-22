package metrics

import (
	"context"
	"sync"
	"time"

	"github.com/dariasmyr/fts-engine/v2/benchmarks/internal/harness"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
)

// EmbeddingClient collects client latency without retaining inputs or provider errors.
type EmbeddingClient struct {
	embedding.Client
	mu        sync.Mutex
	stats     EmbedStats
	successes []time.Duration
}

type EmbedStats struct {
	Calls, Texts, Errors   int
	Bytes                  int64
	SuccessTime, ErrorTime time.Duration
	P50, P95, P99          time.Duration
}

func (c *EmbeddingClient) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	var bytes int64
	for _, text := range texts {
		bytes += int64(len(text))
	}
	start := time.Now()
	vectors, err := c.Client.Embed(ctx, texts)
	elapsed := time.Since(start)

	c.mu.Lock()
	c.stats.Calls++
	c.stats.Texts += len(texts)
	c.stats.Bytes += bytes
	if err != nil {
		c.stats.Errors++
		c.stats.ErrorTime += elapsed
	} else {
		c.stats.SuccessTime += elapsed
		c.successes = append(c.successes, elapsed)
	}
	c.mu.Unlock()
	return vectors, err
}

// FinishPhase drains one phase after its workers have joined.
func (c *EmbeddingClient) FinishPhase() EmbedStats {
	c.mu.Lock()
	stats, samples := c.stats, c.successes
	c.stats, c.successes = EmbedStats{}, nil
	c.mu.Unlock()
	p := harness.Percentiles(samples, 0.50, 0.95, 0.99)
	stats.P50, stats.P95, stats.P99 = p[0], p[1], p[2]
	return stats
}
