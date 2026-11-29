// Package generationstore reads and writes immutable generation files without
// publishing CURRENT. The caller owns the storage operation lock.
package generationstore

import (
	"context"
	"crypto/sha256"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/ssta"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storagefiles"
)

// Descriptor contains a generation's decoded manifest and metadata, without
// loading the referenced segment objects.
type Descriptor struct {
	ID          uint64
	Manifest    generationformat.Manifest
	ManifestRef generationformat.FileRef
	Metadata    ssta.IndexState
}

type Files storagefiles.StoreConfig

func New(l storagefiles.Layout, cfg storagefiles.Settings) Files {
	return Files{Layout: l, Settings: cfg}
}

func (s Files) Open(ctx context.Context, id uint64, expectedHash *[sha256.Size]byte) (Descriptor, error) {
	generation, err := s.Read(ctx, id, expectedHash)
	if err != nil {
		return Descriptor{}, err
	}
	if err := index.ValidateMetadata(ctx, generation.Metadata.IndexMetadata); err != nil {
		return Descriptor{}, storagefiles.MapDomainError(err)
	}
	return generation, nil
}

// Read checks wire files, budgets, and the metadata header before opening any
// segment objects. It does not check domain rules that require scanning rows.
// For metadata-only use, call Open instead.
func (s Files) Read(ctx context.Context, id uint64, expectedHash *[sha256.Size]byte) (Descriptor, error) {
	if err := ctx.Err(); err != nil {
		return Descriptor{}, err
	}
	layout, limits := s.Layout, s.Settings.Limits
	generationPath := layout.Generation(id)
	if err := storagefiles.ValidateDirectory(generationPath); err != nil {
		if expectedHash != nil {
			err = storagefiles.CorruptMissingReference(err)
		}
		return Descriptor{}, err
	}
	manifestData, err := storagefiles.ReadRegularFile(layout.Manifest(id), limits.MaxFileBytes)
	if err != nil {
		if expectedHash != nil {
			err = storagefiles.CorruptMissingReference(err)
		}
		return Descriptor{}, err
	}
	hash := sha256.Sum256(manifestData)
	if expectedHash != nil && hash != *expectedHash {
		return Descriptor{}, storagefiles.ErrCorrupt
	}
	manifest, err := generationformat.DecodeManifest(manifestData, limits.ManifestConfig())
	if err != nil {
		return Descriptor{}, storagefiles.MapFormatError(err)
	}
	if manifest.GenerationID != id {
		return Descriptor{}, storagefiles.ErrCorrupt
	}
	if err := validateManifestObjectRefs(manifest); err != nil {
		return Descriptor{}, err
	}
	if err := validateOpenReferences(uint64(len(manifestData)), manifest, 0, limits); err != nil {
		return Descriptor{}, err
	}
	sstaBytes, err := storagefiles.ReadReferencedFile(layout.Metadata(id), manifest.MetadataRef, limits.MaxFileBytes)
	if err != nil {
		return Descriptor{}, err
	}
	metadata, err := ssta.DecodeState(sstaBytes, limits.StateConfig())
	if err != nil {
		return Descriptor{}, storagefiles.MapFormatError(err)
	}
	generation := Descriptor{
		ID:          id,
		Manifest:    manifest,
		ManifestRef: generationformat.FileRef{Size: uint64(len(manifestData)), SHA256: hash},
		Metadata:    metadata,
	}
	if err := index.ValidateMetadataHeader(metadata.IndexMetadata); err != nil {
		return Descriptor{}, storagefiles.MapDomainError(err)
	}
	if err := s.validateReferences(ctx, generation); err != nil {
		return Descriptor{}, err
	}
	return generation, nil
}
