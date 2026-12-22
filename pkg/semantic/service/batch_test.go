package service_test

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
)

func TestParallelBatches(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	docs := []document.Document{
		testDocument("a", "alpha"), testDocument("b", "beta"), testDocument("c", "gamma"),
		testDocument("d", "delta"), testDocument("e", "epsilon"),
	}
	var active, calls atomic.Int32
	bothStarted := make(chan struct{})
	client, err := embedding.NewClient(embedding.Model{ID: "test", Revision: "v1", Dimensions: 2},
		func(ctx context.Context, texts []string) ([][]float32, error) {
			if active.Add(1) > 2 {
				t.Error("exceeded worker limit")
			}
			defer active.Add(-1)
			if calls.Add(1) == 2 {
				close(bothStarted)
			}
			select {
			case <-bothStarted:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			if len(texts) > 2 {
				t.Errorf("oversized request: %v", texts)
			}
			rows := make([][]float32, len(texts))
			for i, text := range texts {
				rows[i] = []float32{1, float32(text[0])}
			}
			return rows, nil
		})
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := service.DefaultConfig(client.Model())
	if err != nil {
		t.Fatal(err)
	}
	svc, err := service.New(ctx, client, cfg)
	if err != nil {
		t.Fatal(err)
	}
	var progress []int
	opts := service.BatchOptions{Workers: 2, DocumentBatch: 3, EmbedBatch: 2, OnProgress: func(n int) {
		progress = append(progress, n)
	}}
	if err := svc.AddDocumentsParallel(ctx, docs, opts); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 3 || len(progress) != 2 || (progress[0] != 2 && progress[0] != 3) || progress[1] != 5 {
		t.Fatalf("calls=%d progress=%v", calls.Load(), progress)
	}
	if ids, err := svc.DocumentIDs(ctx); err != nil || len(ids) != 0 {
		t.Fatalf("published before commit: %v, %v", ids, err)
	}
	if err := svc.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	ids, err := svc.DocumentIDs(ctx)
	slices.Sort(ids)
	if err != nil || !slices.Equal(ids, []document.ID{"a", "b", "c", "d", "e"}) {
		t.Fatalf("committed IDs: %v, %v", ids, err)
	}
	p, err := service.NewPipeline(client, cfg)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := service.EncodeDocumentsParallel(ctx, p, docs, opts)
	if err != nil {
		t.Fatal(err)
	}
	for i, doc := range docs {
		if len(rows[i]) != 1 || rows[i][0].Ref.DocID != doc.ID || rows[i][0].Embedding[1] != float32(doc.Fields[document.DefaultField].Text[0]) {
			t.Fatalf("incorrect mapping for %s: %v", doc.ID, rows[i])
		}
	}
}

func TestParallelFailureCancelsAndJoinsWorkers(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	failure := errors.New("embedding unavailable")
	started, stopped := make(chan struct{}), make(chan struct{})
	client, err := embedding.NewClient(embedding.Model{ID: "test", Revision: "v1", Dimensions: 2},
		func(ctx context.Context, texts []string) ([][]float32, error) {
			switch texts[0] {
			case "wait":
				close(started)
				defer close(stopped)
				<-ctx.Done()
				return nil, ctx.Err()
			case "fail":
				select {
				case <-started:
					return nil, failure
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			default:
				t.Error("started queued document after failure")
				return nil, failure
			}
		})
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := service.DefaultConfig(client.Model())
	if err != nil {
		t.Fatal(err)
	}
	svc, err := service.New(ctx, client, cfg)
	if err != nil {
		t.Fatal(err)
	}
	docs := []document.Document{testDocument("a", "wait"), testDocument("b", "fail"), testDocument("c", "queued")}
	err = svc.AddDocumentsParallel(ctx, docs, service.BatchOptions{Workers: 2, EmbedBatch: 1})
	if !errors.Is(err, failure) {
		t.Fatalf("lost initial error: %v", err)
	}
	select {
	case <-stopped:
	default:
		t.Fatal("returned with worker still running")
	}
}
