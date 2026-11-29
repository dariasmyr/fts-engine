package storage

import (
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage/internal/files"
)

type (
	Checkpoint  = files.Checkpoint
	Checkpoints = files.Checkpoints
)

const (
	CheckpointWriteVectors       = files.CheckpointWriteVectors
	CheckpointWriteGraph         = files.CheckpointWriteGraph
	CheckpointSyncSegment        = files.CheckpointSyncSegment
	CheckpointRenameSegment      = files.CheckpointRenameSegment
	CheckpointSyncReusedSegments = files.CheckpointSyncReusedSegments
	CheckpointWriteState         = files.CheckpointWriteState
	CheckpointWriteManifest      = files.CheckpointWriteManifest
	CheckpointSyncGeneration     = files.CheckpointSyncGeneration
	CheckpointRenameGeneration   = files.CheckpointRenameGeneration
	CheckpointWriteCurrent       = files.CheckpointWriteCurrent
	CheckpointReplaceCurrent     = files.CheckpointReplaceCurrent
	CheckpointSyncRoot           = files.CheckpointSyncRoot
)

func NewCheckpoints(before, after func(Checkpoint) error) Checkpoints {
	return files.NewCheckpoints(before, after)
}
