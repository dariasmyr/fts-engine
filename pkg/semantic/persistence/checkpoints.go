package persistence

import (
	"context"
)

type checkpoint string

const (
	checkpointReadCanonical       checkpoint = "read_canonical"
	checkpointSyncParent          checkpoint = "sync_parent"
	checkpointBarrier             checkpoint = "current_barrier"
	checkpointPruneGenerations    checkpoint = "prune_generations"
	checkpointIdentityProbe       checkpoint = "identity_probe"
	checkpointWriteVectors        checkpoint = "write_vectors"
	checkpointWriteGraph          checkpoint = "write_graph"
	checkpointSyncSegment         checkpoint = "sync_segment"
	checkpointRenameSegment       checkpoint = "rename_segment"
	checkpointVerifyReusedSegment checkpoint = "verify_reused_segment"
	checkpointWriteState          checkpoint = "write_state"
	checkpointWriteManifest       checkpoint = "write_manifest"
	checkpointSyncGeneration      checkpoint = "sync_generation"
	checkpointRenameGeneration    checkpoint = "rename_generation"
	checkpointWriteCurrent        checkpoint = "write_current"
	checkpointReplaceCurrent      checkpoint = "replace_current"
	checkpointSyncRoot            checkpoint = "sync_root"
	checkpointCloseLock           checkpoint = "close_lock"
)

type checkpoints struct{ beforeStep, afterStep func(checkpoint) error }

func (c checkpoints) before(ctx context.Context, checkpoint checkpoint) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.beforeStep == nil {
		return nil
	}
	return c.beforeStep(checkpoint)
}

func (c checkpoints) after(checkpoint checkpoint) error {
	if c.afterStep == nil {
		return nil
	}
	return c.afterStep(checkpoint)
}
