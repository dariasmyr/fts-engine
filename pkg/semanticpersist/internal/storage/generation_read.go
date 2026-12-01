package storage

import (
	"context"
	"crypto/sha256"
	"io"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/ssta"
)

// Descriptor contains a generation's decoded manifest and metadata, without
// loading the referenced segment objects.
type Descriptor struct {
	ID          uint64
	Manifest    generationformat.Manifest
	ManifestRef generationformat.FileRef
	Metadata    ssta.IndexMetadata
}

// ReadGeneration checks wire files, budgets, and the metadata header. It does
// not open segment objects or validate domain rules that require scanning rows.
// ReadCurrentGeneration classifies a missing generation or manifest as corrupt;
// an explicit lookup leaves these errors as os.ErrNotExist.
func (o *Operation) ReadGeneration(ctx context.Context, id uint64, expectedHash *[sha256.Size]byte) (Descriptor, error) {
	if err := ctx.Err(); err != nil {
		return Descriptor{}, err
	}
	layout, limits := o.layout, o.settings.Limits
	generationPath := layout.Generation(id)
	if err := validateDirectory(generationPath); err != nil {
		return Descriptor{}, err
	}
	manifestData, err := readRegularFile(layout.Manifest(id), limits.MaxFileBytes)
	if err != nil {
		return Descriptor{}, err
	}
	hash := sha256.Sum256(manifestData)
	if expectedHash != nil && hash != *expectedHash {
		return Descriptor{}, ErrCorrupt
	}
	manifest, err := generationformat.DecodeManifest(manifestData, limits.ManifestConfig())
	if err != nil {
		return Descriptor{}, MapFormatError(err)
	}
	if manifest.GenerationID != id {
		return Descriptor{}, ErrCorrupt
	}
	if err := validateSegmentRefs(manifest.Segments); err != nil {
		return Descriptor{}, err
	}
	if err := validateOpenReferences(uint64(len(manifestData)), manifest, 0, limits); err != nil {
		return Descriptor{}, err
	}
	metadata, err := readFile(layout.Metadata(id), manifest.MetadataRef, limits.MaxFileBytes, func(reader io.Reader) (ssta.IndexMetadata, error) {
		return ssta.ReadState(ctx, reader, manifest.MetadataRef, limits.StateConfig())
	})
	if err != nil {
		return Descriptor{}, MapFormatError(err)
	}
	generation := Descriptor{
		ID:          id,
		Manifest:    manifest,
		ManifestRef: generationformat.FileRef{Size: uint64(len(manifestData)), SHA256: hash},
		Metadata:    metadata,
	}
	if err := index.ValidateMetadataHeader(metadata.IndexMetadata); err != nil {
		return Descriptor{}, MapDomainError(err)
	}
	if err := o.validateReferences(ctx, generation); err != nil {
		return Descriptor{}, err
	}
	return generation, nil
}
