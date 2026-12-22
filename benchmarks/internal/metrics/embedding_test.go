package metrics

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
)

func TestEmbeddingClientConcurrentCalls(t *testing.T) {
	model := embedding.Model{ID: "test", Revision: "1", Dimensions: 2, ContextTokens: 32}
	ctx := t.Context()
	failure := errors.New("unavailable")
	input := []string{"π", "oak"}
	want := [][]float32{{3, 4}, {1, 0}}
	client, err := embedding.NewClient(model, func(got context.Context, texts []string) ([][]float32, error) {
		if got != ctx {
			t.Error("context changed")
		}
		if len(texts) == 1 {
			return nil, failure
		}
		if !reflect.DeepEqual(texts, input) {
			t.Errorf("unexpected texts: %q", texts)
		}
		return want, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	m := &EmbeddingClient{Client: client}
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			if got, err := m.Embed(ctx, input); err != nil || !reflect.DeepEqual(got, want) {
				t.Errorf("Embed: %v, %v", got, err)
			}
		})
	}
	wg.Wait()
	if s := m.FinishPhase(); m.Model() != model || s.Calls != 16 || s.Texts != 32 || s.Bytes != 80 || s.Errors != 0 {
		t.Fatalf("document phase: %+v", s)
	}
	if _, err := m.Embed(ctx, input[:1]); err != failure {
		t.Fatalf("error changed: %v", err)
	}
	if s := m.FinishPhase(); s.Errors != 1 || s.Calls != 1 || s.Bytes != 2 || s.SuccessTime != 0 || s.P99 != 0 {
		t.Fatalf("failed query: %+v", s)
	}
}
