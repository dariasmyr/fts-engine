package generationstore

import (
	"context"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
	"github.com/dariasmyr/fts-engine/v2/internal/format"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage/segment"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storagefiles"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/matrix"
)

func (s Files) validateReferences(ctx context.Context, generation Descriptor) error {
	if err := storagefiles.ValidateStoredPipeline(generation.Metadata.Config, generation.Metadata.Pipeline); err != nil {
		return err
	}
	if err := validateMatrixReferences(ctx, generation.Metadata.IndexMetadata, generation.Manifest.Segments); err != nil {
		return err
	}
	return validateOpenReferences(generation.ManifestRef.Size, generation.Manifest, generation.Metadata.Config.Dimensions, s.Settings.Limits)
}

func validateOpenReferences(manifestBytes uint64, value generationformat.Manifest, dimensions int, limits storagefiles.Limits) error {
	if value.MetadataRef.Size > limits.MaxFileBytes {
		return storagefiles.ErrLimitExceeded
	}
	estimate := manifestBytes
	components := []struct{ size, multiplier uint64 }{{value.MetadataRef.Size, 16}}
	for _, segment := range value.Segments {
		if segment.Vectors.Size > min(limits.MaxFileBytes, limits.MaxVectorBytes+matrix.FileOverhead) || segment.Graph.Size > min(limits.MaxFileBytes, limits.MaxGraphBytes) {
			return storagefiles.ErrLimitExceeded
		}
		components = append(
			components,
			struct{ size, multiplier uint64 }{segment.Vectors.Size, 4},
			struct{ size, multiplier uint64 }{segment.Graph.Size, 8},
		)
	}
	for _, component := range components {
		weighted, ok := format.CheckedMultiplyUint64(component.size, component.multiplier)
		if !ok {
			return storagefiles.ErrLimitExceeded
		}
		estimate, ok = format.CheckedAddUint64(estimate, weighted)
		if !ok {
			return storagefiles.ErrLimitExceeded
		}
	}
	if dimensions < 0 || dimensions > limits.MaxDimensions {
		return storagefiles.ErrLimitExceeded
	}
	scratchBytes, ok := format.CheckedMultiplyUint64(uint64(dimensions), 8)
	if !ok {
		return storagefiles.ErrLimitExceeded
	}
	estimate, ok = format.CheckedAddUint64(estimate, scratchBytes)
	if !ok || estimate > limits.MaxOpenBytes {
		return storagefiles.ErrLimitExceeded
	}
	return nil
}

func validateManifestObjectRefs(manifest generationformat.Manifest) error {
	for _, ref := range manifest.Segments {
		if !segment.ValidObjectID(ref.ObjectID) || ref.ObjectID != segment.ObjectID(ref.Vectors, ref.Graph) {
			return storagefiles.ErrCorrupt
		}
	}
	return nil
}

// SVEC v2 and v3 have identical fixed overhead. This checks shape metadata
// without opening a file; Load still checks spec, graph binding and topology.
func validateMatrixReferences(ctx context.Context, metadata index.IndexMetadata, refs []generationformat.SegmentRef) error {
	if len(metadata.Segments) != len(refs) {
		return storagefiles.ErrCorrupt
	}
	for i, segment := range metadata.Segments {
		if err := contextcheck.PeriodicError(ctx, i); err != nil {
			return err
		}
		size, err := matrix.FileSize(len(segment.Rows), metadata.Config.Dimensions)
		if err != nil || size != refs[i].Vectors.Size {
			return fmt.Errorf("%w: segment %d matrix size disagrees with state", storagefiles.ErrCorrupt, segment.ID)
		}
	}
	return ctx.Err()
}
