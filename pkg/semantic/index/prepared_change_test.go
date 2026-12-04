package index

import (
	"context"
	"errors"
	"testing"
)

func TestPreparedCommitCloseAndRetry(t *testing.T) {
	i := compactionTestIndex(t, 1)
	old := i.View()
	addTestDocument(t, i, "pending", testChunk("pending", "chunk", 1, 2))
	change, err := i.PrepareCommit(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer change.Close()
	alias := change
	want := change.Snapshot.Revision
	if i.View() != old {
		t.Fatal("prepare published the view")
	}
	change.Close()
	alias.Publish()
	if _, err := i.Snapshot(t.Context()); !errors.Is(err, ErrPendingMutations) || i.View() != old {
		t.Fatalf("abort changed state: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	retry, err := i.PrepareCommit(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer retry.Close()
	cancel()
	retry.Publish()
	got, err := i.Snapshot(t.Context())
	if err != nil || got.Revision != want {
		t.Fatalf("published revision %+v, want %+v (%v)", got.Revision, want, err)
	}
}

func TestPrepareRejectsStaleCandidateAndReleasesGate(t *testing.T) {
	i := compactionTestIndex(t, 1)
	ctx := t.Context()
	old := i.View()
	if err := i.lockMutations(ctx); err != nil {
		t.Fatal(err)
	}
	candidate, err := i.prepareCommitCandidate(ctx)
	if err != nil {
		t.Fatal(err)
	}
	candidate.preconditions.segmentID++
	if _, err := i.preparePublication(ctx, candidate); !errors.Is(err, ErrInternalState) {
		t.Fatalf("stale candidate: %v", err)
	}
	change, err := i.PrepareCompaction(ctx, CompactOptions{SegmentIDs: []SegmentID{}})
	if err != nil {
		t.Fatal(err)
	}
	defer change.Close()
	change.Publish()
	if i.View() != old {
		t.Fatal("empty compaction changed view")
	}
}
