package persistence

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
)

type storeWriteFault struct {
	name            string
	step            checkpoint
	after           bool
	currentReplaced bool
}

func storeWriteFaults() []storeWriteFault {
	return []storeWriteFault{
		{"before-vectors", checkpointWriteVectors, false, false},
		{"before-generation-rename", checkpointRenameGeneration, false, false},
		{"before-CURRENT", checkpointReplaceCurrent, false, false},
		{"after-CURRENT", checkpointReplaceCurrent, true, true},
		{"root-sync", checkpointSyncRoot, false, true},
		{"lock-close", checkpointCloseLock, true, true},
	}
}

func TestStoreCommitAndCompactWriteFailures(t *testing.T) {
	for _, mode := range []string{"raw", "model-backed"} {
		for _, op := range []string{"commit", "manual", "policy"} {
			for _, f := range storeWriteFaults() {
				t.Run(mode+"/"+op+"/"+f.name, func(t *testing.T) {
					t.Parallel()
					testStoreWriteFailure(t, mode, op, f)
				})
			}
		}
	}
}

func testStoreWriteFailure(t *testing.T, mode, op string, f storeWriteFault) {
	t.Helper()
	ctx, root := t.Context(), t.TempDir()
	config := newTestIndex(t).Config()
	var opts CreateOptions
	var loadOpts OpenOptions
	if mode == "model-backed" {
		model := newLineageTestClient(t).Model()
		conf, err := fixtureConfig(model)
		if err != nil {
			t.Fatal(err)
		}
		config = conf.Index
		opts.Pipeline = &conf.Pipeline
		loadOpts.ExpectedModel = &model
	}
	store, err := Create(ctx, root, config, opts)
	if err != nil {
		t.Fatal(err)
	}
	idx := store.Index()
	snapshot := idx.Snapshot
	stage := func(id string) error { return stageTestDocument(ctx, idx, document.ID(id), []float32{1, 2}) }
	for _, id := range []string{"one", "two"} {
		if err := stage(id); err != nil {
			t.Fatal(err)
		}
		if err := idx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	previous := store.Status().Generation
	old, err := snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if op == "commit" {
		if err := stage("three"); err != nil {
			t.Fatal(err)
		}
	}
	injected := errors.New("store write failure: " + f.name)
	hook := func(step checkpoint) error {
		if step == f.step {
			return injected
		}
		return nil
	}
	if f.after {
		store.cfg.checkpoints.afterStep = hook
	} else {
		store.cfg.checkpoints.beforeStep = hook
	}
	if op == "commit" {
		err = idx.Commit(ctx)
	} else {
		opts := index.CompactOptions{}
		if op == "policy" {
			opts.Policy = &index.CompactionPolicy{MergeSegmentThreshold: 2}
		}
		_, err = idx.Compact(ctx, opts)
	}
	wantDisk := previous
	wantErr := injected
	wantState := StoreReady
	if f.currentReplaced {
		wantDisk.ID++
		wantDisk.ManifestHash = testManifestHash(t, root, wantDisk.ID)
		wantErr = ErrIndeterminate
		wantState = StoreIndeterminate
	}
	if store.Status() != (StoreStatus{State: wantState, Generation: previous}) || !errors.Is(err, wantErr) || !strings.Contains(err.Error(), injected.Error()) {
		t.Fatalf("store write: %+v, %v", store.Status(), err)
	}
	disk := func(want Generation) index.Snapshot {
		t.Helper()
		loaded, err := Open(ctx, root, loadOpts)
		if err != nil || loaded.Status().Generation != want {
			t.Fatalf("open: %v, want %v", err, want)
		}
		s, err := loaded.Index().Snapshot(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	current := disk(wantDisk)
	ram, err := snapshot(ctx)
	if !f.currentReplaced && op == "commit" {
		if !errors.Is(err, index.ErrPendingMutations) {
			t.Fatalf("pending batch lost: %v", err)
		}
	} else if err != nil || !reflect.DeepEqual(ram.Metadata(), current.Metadata()) {
		t.Fatalf("RAM does not match CURRENT: %v", err)
	}
	if changed := !reflect.DeepEqual(current.Metadata(), old.Metadata()); changed != f.currentReplaced {
		t.Fatalf("CURRENT changed = %v; want %v", changed, f.currentReplaced)
	}
	if f.currentReplaced {
		if err := RestoreGeneration(ctx, root, RestoreGenerationOptions{Generation: previous}); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(disk(previous).Metadata(), old.Metadata()) {
			t.Fatal("rollback did not restore original metadata")
		}
	}
}
