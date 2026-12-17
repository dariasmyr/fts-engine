package persistence

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
)

type publicationFault struct {
	name             string
	step             checkpoint
	after, published bool
}

func TestDurablePublicationFaults(t *testing.T) {
	for _, mode := range []string{"raw", "service"} {
		for _, op := range []string{"commit", "manual", "policy"} {
			for _, f := range []publicationFault{
				{"before-vectors", checkpointWriteVectors, false, false},
				{"before-CURRENT", checkpointReplaceCurrent, false, false},
				{"after-CURRENT", checkpointReplaceCurrent, true, true},
				{"root-sync", checkpointSyncRoot, false, true},
				{"lock-close", checkpointCloseLock, true, true},
			} {
				t.Run(mode+"/"+op+"/"+f.name, func(t *testing.T) {
					t.Parallel()
					testPublicationFault(t, mode, op, f)
				})
			}
		}
	}
}

func testPublicationFault(t *testing.T, mode, op string, f publicationFault) {
	t.Helper()
	ctx, root := t.Context(), t.TempDir()
	idx := newTestIndex(t)
	var svc *service.Service
	var pipeline *service.PipelineConfig
	var loadOpts LoadOptions
	snapshot := idx.Snapshot
	commit, compact := idx.Commit, idx.Compact
	stage := func(id string) error { return stageTestDocument(ctx, idx, document.ID(id), []float32{1, 2}) }
	if mode == "service" {
		client := newLineageTestClient(t)
		conf, err := service.DefaultConfig(client.Model())
		if err != nil {
			t.Fatal(err)
		}
		svc, err = service.New(client, conf)
		if err != nil {
			t.Fatal(err)
		}
		loadOpts.Client, pipeline, snapshot = client, &conf.Pipeline, svc.Snapshot
		commit, compact = svc.Commit, svc.Compact
		stage = func(id string) error { return svc.AddDocument(ctx, persistenceDocument(id)) }
	}
	var previous Generation
	for _, id := range []string{"one", "two"} {
		if err := stage(id); err != nil {
			t.Fatal(err)
		}
		opts := SaveOptions{ExpectedCurrentGeneration: &previous}
		var err error
		if svc != nil {
			previous, err = CommitAndSaveService(ctx, root, svc, opts)
		} else {
			previous, err = CommitAndSave(ctx, root, idx, opts)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	old, err := snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if op == "commit" {
		if err := stage("three"); err != nil {
			t.Fatal(err)
		}
	}
	cfg, err := newSettings(Limits{})
	if err != nil {
		t.Fatal(err)
	}
	injected := errors.New("publication fault: " + f.name)
	hook := func(step checkpoint) error {
		if step == f.step {
			return injected
		}
		return nil
	}
	if f.after {
		cfg.checkpoints.afterStep = hook
	} else {
		cfg.checkpoints.beforeStep = hook
	}
	var saved saveResult
	before := saved.beforePublish(ctx, root, pipeline, previous, &cfg, readSaveBase)
	if op == "commit" {
		err = commit(ctx, before)
	} else {
		opts := index.CompactOptions{BeforePublish: before}
		if op == "policy" {
			opts.Policy = &index.CompactionPolicy{MergeSegmentThreshold: 2}
		}
		_, err = compact(ctx, opts)
	}
	got, err := saved.result(err)
	wantDisk := previous
	wantReturn := Generation{}
	wantErr := injected
	if f.published {
		wantDisk.ID++
		wantErr = ErrIndeterminate
	}
	if f.step == checkpointCloseLock {
		wantReturn = wantDisk
	}
	if got != wantReturn || !errors.Is(err, wantErr) || !strings.Contains(err.Error(), injected.Error()) {
		t.Fatalf("publication = %v, %v; want %v, %v", got, err, wantReturn, wantErr)
	}
	disk := func(want Generation) index.Snapshot {
		t.Helper()
		loaded, err := Load(ctx, root, loadOpts)
		if err != nil || loaded.Generation != want {
			t.Fatalf("Load = generation %v, %v; want %v", loaded.Generation, err, want)
		}
		var s index.Snapshot
		if svc != nil {
			s, err = loaded.Service.Snapshot(ctx)
		} else {
			s, err = loaded.Index.Snapshot(ctx)
		}
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	current := disk(wantDisk)
	ram, err := snapshot(ctx)
	if !f.published && op == "commit" {
		if !errors.Is(err, index.ErrPendingMutations) {
			t.Fatalf("pending batch lost: %v", err)
		}
	} else if err != nil || !reflect.DeepEqual(ram.Metadata(), current.Metadata()) {
		t.Fatalf("RAM does not match CURRENT: %v", err)
	}
	if changed := !reflect.DeepEqual(current.Metadata(), old.Metadata()); changed != f.published {
		t.Fatalf("disk candidate publication = %v; want %v", changed, f.published)
	}
	if f.published {
		if err := SetCurrentGeneration(ctx, root, SetCurrentGenerationOptions{Generation: previous}); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(disk(previous).Metadata(), old.Metadata()) {
			t.Fatal("rollback did not restore original metadata")
		}
	}
}
