package generationstore

import (
	"context"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
	"github.com/dariasmyr/fts-engine/v2/internal/format"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage/internal/files"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage/segment"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/matrix"
)

func (s Files) validateReferences(ctx context.Context, generation Descriptor) error {
	if err := validatePipeline(generation.Metadata); err != nil {
		return err
	}
	if err := validateMatrixReferences(ctx, generation.Metadata.IndexMetadata, generation.Manifest.Segments); err != nil {
		return err
	}
	return validateOpenReferences(generation.ManifestRef.Size, generation.Manifest, generation.Metadata.Config.Dimensions, s.limits)
}

func validateOpenReferences(manifestBytes uint64, value generationformat.Manifest, dimensions int, limits files.Limits) error {
	if value.MetadataRef.Size > limits.MaxFileBytes {
		return files.ErrLimitExceeded
	}
	estimate := manifestBytes
	components := []struct{ size, multiplier uint64 }{{value.MetadataRef.Size, 16}}
	for _, segment := range value.Segments {
		if segment.Vectors.Size > min(limits.MaxFileBytes, limits.MaxVectorBytes+matrix.MatrixFileOverhead) || segment.Graph.Size > min(limits.MaxFileBytes, limits.MaxGraphBytes) {
			return files.ErrLimitExceeded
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
			return files.ErrLimitExceeded
		}
		estimate, ok = format.CheckedAddUint64(estimate, weighted)
		if !ok {
			return files.ErrLimitExceeded
		}
	}
	if dimensions < 0 || dimensions > limits.MaxDimensions {
		return files.ErrLimitExceeded
	}
	scratchBytes, ok := format.CheckedMultiplyUint64(uint64(dimensions), 8)
	if !ok {
		return files.ErrLimitExceeded
	}
	estimate, ok = format.CheckedAddUint64(estimate, scratchBytes)
	if !ok || estimate > limits.MaxOpenBytes {
		return files.ErrLimitExceeded
	}
	return nil
}

func validateManifestObjectRefs(manifest generationformat.Manifest) error {
	for _, ref := range manifest.Segments {
		if !segment.ValidObjectID(ref.ObjectID) || ref.ObjectID != segment.ObjectID(ref.Vectors, ref.Graph) {
			return files.ErrCorrupt
		}
	}
	return nil
}

// SVEC v2 and v3 have identical fixed overhead. This checks shape metadata
// without opening a file; Load still checks spec, graph binding and topology.
func validateMatrixReferences(ctx context.Context, metadata index.IndexMetadata, refs []generationformat.SegmentRef) error {
	if len(metadata.Segments) != len(refs) {
		return files.ErrCorrupt
	}
	for i, segment := range metadata.Segments {
		if err := contextcheck.PeriodicError(ctx, i); err != nil {
			return err
		}
		size, err := matrix.MatrixFileSize(len(segment.Rows), metadata.Config.Dimensions)
		if err != nil || size != refs[i].Vectors.Size {
			return fmt.Errorf("%w: segment %d matrix size disagrees with state", files.ErrCorrupt, segment.ID)
		}
	}
	return ctx.Err()
}
