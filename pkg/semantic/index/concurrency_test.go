package index

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
)

func TestCanceledWriterWaitingForCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started, release := make(chan struct{}), make(chan struct{})
		writer := &testPersistence{save: func(indexSnapshot) error {
			close(started)
			<-release
			return nil
		}}
		idx := newTestIndex(t, writer)
		addTestDocument(t, idx, "a", testChunk("a", "1", 1, 0))
		committed := make(chan error, 1)
		go func() { committed <- idx.Commit(t.Context()) }()
		<-started
		ctx, cancel := context.WithCancel(t.Context())
		deleted := make(chan error, 1)
		go func() { deleted <- idx.DeleteDocument(ctx, "a") }()
		synctest.Wait()
		cancel()
		err := <-deleted
		close(release)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("waiting delete: %v", err)
		}
		if err := <-committed; err != nil {
			t.Fatal(err)
		}
		assertDocumentIDs(t, idx, []document.ID{"a"})
		if err := idx.DeleteDocument(t.Context(), "a"); err != nil {
			t.Fatal(err)
		}
	})
}

func TestSearchViewSurvivesRollbackAndPrune(t *testing.T) {
	s := createTestStore(t)
	base := storeAdd(t, s, "base")
	storeAdd(t, s, "branch")
	view := s.Index().View()
	ctx := t.Context()
	search := func() error {
		r, err := view.Search(ctx, [][]float32{{1, 2}}, 2, QueryConfig{})
		if err != nil {
			return err
		}
		if len(r.Hits) != 2 || r.Hits[0].BestChunk.DocID != "base" || r.Hits[1].BestChunk.DocID != "branch" {
			return fmt.Errorf("old view changed: %+v", r.Hits)
		}
		return nil
	}
	started, stop := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		err := search()
		close(started)
		for err == nil {
			select {
			case <-stop:
				done <- search()
				return
			default:
				err = search()
			}
		}
		done <- err
	}()
	defer func() {
		close(stop)
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	<-started
	if err := RestoreGeneration(ctx, s.state.root, RestoreGenerationOptions{Generation: base}); err != nil {
		t.Fatal(err)
	}
	if _, err := Prune(ctx, s.state.root, PruneOptions{RetainGenerations: 1}); err != nil {
		t.Fatal(err)
	}
	assertDocumentIDs(t, reopenTestStore(t, s).Index(), []document.ID{"base"})
}

func TestConcurrentSearchDuringSave(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	idx := newStoreTestIndex(t)
	addTestSegment(t, ctx, idx)

	generation, err := writeFixture(ctx, root, idx, fixtureOptions{
		ExpectedCurrentGeneration: &Generation{},
	})
	if err != nil {
		t.Fatal(err)
	}

	start := make(chan struct{})
	searchDone := make(chan error, 1)
	go func() {
		<-start
		query := [][]float32{{1, 2}}
		for range 500 {
			result, err := idx.Search(ctx, query, 1, QueryConfig{})
			if err != nil {
				searchDone <- err
				return
			}
			if len(result.Hits) != 1 || result.Hits[0].BestChunk.DocID != "doc" {
				searchDone <- fmt.Errorf("search hits = %+v, want doc", result.Hits)
				return
			}
		}
		searchDone <- nil
	}()

	close(start)
	for range 3 {
		generation, err = writeFixture(ctx, root, idx, fixtureOptions{
			ExpectedCurrentGeneration: &generation,
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := <-searchDone; err != nil {
		t.Fatal(err)
	}
}
