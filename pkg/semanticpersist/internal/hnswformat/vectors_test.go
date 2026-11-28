package hnswformat

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func TestVectorFileLayoutIsReproducible(t *testing.T) {
	t.Parallel()

	data, _ := testVectorFile(t, 4, 2)
	const wantSize = 76
	const wantHash = "17bdb4fbdd67165195b299db67e6c0e11379a4942e53cee3bc17c3b1827a221a"
	if len(data) != wantSize {
		t.Fatalf("vector file size = %d, want %d", len(data), wantSize)
	}
	if got := fmt.Sprintf("%x", sha256.Sum256(data)); got != wantHash {
		t.Fatalf("vector file SHA-256 = %s, want %s", got, wantHash)
	}
}

func TestDecodeVectorFileCancellation(t *testing.T) {
	data, limits := testVectorFile(t, 1024, 64)

	t.Run("nil context", func(t *testing.T) {
		var nilContext context.Context
		if _, _, err := DecodeVectorFile(nilContext, data, limits); !errors.Is(err, vector.ErrNilContext) {
			t.Fatalf("DecodeVectorFile error = %v, want vector.ErrNilContext", err)
		}
	})

	t.Run("pre-canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, _, err := DecodeVectorFile(ctx, data, limits); !errors.Is(err, context.Canceled) {
			t.Fatalf("DecodeVectorFile error = %v, want context.Canceled", err)
		}
	})

	t.Run("during component decode", func(t *testing.T) {
		ctx := newCancelAfterChecksContext(8)
		if _, _, err := DecodeVectorFile(ctx, data, limits); !errors.Is(err, context.Canceled) {
			t.Fatalf("DecodeVectorFile error = %v, want context.Canceled", err)
		}
	})
}

func testVectorFile(t testing.TB, rows, dimensions int) ([]byte, Config) {
	t.Helper()
	spec, err := vector.NewSpec(dimensions, vector.MetricL2Squared)
	if err != nil {
		t.Fatal(err)
	}
	builder, err := vector.NewMatrixBuilder(spec.Dimensions(), spec.Metric(), rows)
	if err != nil {
		t.Fatal(err)
	}
	for range rows {
		if err := builder.AddCanonical(make([]float32, dimensions)); err != nil {
			t.Fatal(err)
		}
	}
	store, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}
	limits := Config{
		MaxDimensions:  dimensions,
		MaxVectors:     rows,
		MaxVectorBytes: uint64(rows * dimensions * float32ByteSize),
		MaxK:           rows,
	}
	var output bytes.Buffer
	if _, err := WriteVectorFile(context.Background(), &output, store, rows, limits); err != nil {
		t.Fatal(err)
	}
	return output.Bytes(), limits
}

type cancelAfterChecksContext struct {
	remaining int
	done      chan struct{}
	canceled  bool
}

func newCancelAfterChecksContext(checks int) *cancelAfterChecksContext {
	return &cancelAfterChecksContext{remaining: checks, done: make(chan struct{})}
}

func (c *cancelAfterChecksContext) Deadline() (time.Time, bool) { return time.Time{}, false }
func (c *cancelAfterChecksContext) Done() <-chan struct{}       { return c.done }
func (c *cancelAfterChecksContext) Value(any) any               { return nil }

func (c *cancelAfterChecksContext) Err() error {
	if c.canceled {
		return context.Canceled
	}
	c.remaining--
	if c.remaining == 0 {
		c.canceled = true
		close(c.done)
		return context.Canceled
	}
	return nil
}
