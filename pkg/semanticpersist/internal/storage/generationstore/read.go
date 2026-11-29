// Package generationstore reads and writes immutable generation files without
// publishing CURRENT. The caller owns the storage operation lock.
package generationstore

import (
	"context"
	"crypto/sha256"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/ssta"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage/internal/files"
)

// Descriptor contains a generation's decoded manifest and metadata, without
// loading the referenced segment objects.
type Descriptor struct {
	ID          uint64
	Manifest    generationformat.Manifest
	ManifestRef generationformat.FileRef
	Metadata    ssta.IndexState
}

type Files struct {
	layout      files.Layout
	limits      files.Limits
	checkpoints files.Checkpoints
}

func New(l files.Layout, cfg files.Settings) Files {
	return Files{layout: l, limits: cfg.Limits, checkpoints: cfg.Checkpoints}
}

// DecodeMetadata reads the SSTA payload without opening any of its references.
func DecodeMetadata(data []byte, limits files.Limits) (ssta.IndexState, error) {
	metadata, err := ssta.DecodeState(data, sstaConfig(limits))
	return metadata, files.MapFormatError(err)
}

func (s Files) Open(ctx context.Context, id uint64, expectedHash *[sha256.Size]byte) (Descriptor, error) {
	generation, err := s.Read(ctx, id, expectedHash)
	if err != nil {
		return Descriptor{}, err
	}
	if err := ValidateIndexMetadata(ctx, generation.Metadata); err != nil {
		return Descriptor{}, err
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
	generationPath := s.layout.Generation(id)
	if err := files.ValidateDirectory(generationPath); err != nil {
		if expectedHash != nil {
			err = files.CorruptMissingReference(err)
		}
		return Descriptor{}, err
	}
	manifestData, err := files.ReadRegularFile(s.layout.Manifest(id), s.limits.MaxFileBytes)
	if err != nil {
		if expectedHash != nil {
			err = files.CorruptMissingReference(err)
		}
		return Descriptor{}, err
	}
	hash := sha256.Sum256(manifestData)
	if expectedHash != nil && hash != *expectedHash {
		return Descriptor{}, files.ErrCorrupt
	}
	manifest, err := generationformat.DecodeManifest(manifestData, s.limits.ManifestConfig())
	if err != nil {
		return Descriptor{}, files.MapFormatError(err)
	}
	if manifest.GenerationID != id {
		return Descriptor{}, files.ErrCorrupt
	}
	if err := validateManifestObjectRefs(manifest); err != nil {
		return Descriptor{}, err
	}
	if err := validateOpenReferences(uint64(len(manifestData)), manifest, 0, s.limits); err != nil {
		return Descriptor{}, err
	}
	sstaBytes, err := files.ReadReferencedFile(s.layout.Metadata(id), manifest.MetadataRef, s.limits.MaxFileBytes)
	if err != nil {
		return Descriptor{}, err
	}
	metadata, err := DecodeMetadata(sstaBytes, s.limits)
	if err != nil {
		return Descriptor{}, err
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
	if err := s.validateReferences(ctx, generation); err != nil {
		return Descriptor{}, err
	}
	return generation, nil
}
