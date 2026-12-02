package storage

import "context"

type Checkpoint string

const (
	CheckpointWriteVectors        Checkpoint = "write_vectors"
	CheckpointWriteGraph          Checkpoint = "write_graph"
	CheckpointSyncSegment         Checkpoint = "sync_segment"
	CheckpointRenameSegment       Checkpoint = "rename_segment"
	CheckpointVerifyReusedSegment Checkpoint = "verify_reused_segment"
	CheckpointWriteState          Checkpoint = "write_state"
	CheckpointWriteManifest       Checkpoint = "write_manifest"
	CheckpointSyncGeneration      Checkpoint = "sync_generation"
	CheckpointRenameGeneration    Checkpoint = "rename_generation"
	CheckpointWriteCurrent        Checkpoint = "write_current"
	CheckpointReplaceCurrent      Checkpoint = "replace_current"
	CheckpointSyncRoot            Checkpoint = "sync_root"
)

type Checkpoints struct{ beforeStep, afterStep func(Checkpoint) error }

func NewCheckpoints(before, after func(Checkpoint) error) Checkpoints {
	return Checkpoints{beforeStep: before, afterStep: after}
}

func (c Checkpoints) Before(ctx context.Context, checkpoint Checkpoint) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.beforeStep == nil {
		return nil
	}
	return c.beforeStep(checkpoint)
}

func (c Checkpoints) After(checkpoint Checkpoint) error {
	if c.afterStep == nil {
		return nil
	}
	return c.afterStep(checkpoint)
}
