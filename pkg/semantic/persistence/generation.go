package persistence

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/internal/fsio"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence/internal/generationcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence/internal/statecodec"
)

// Generation identifies one persistence generation.
type Generation struct{ ID uint64 }

func (o *operation) installGeneration(
	ctx context.Context,
	id uint64,
	state statecodec.PreparedState,
	segments []generationcodec.SegmentRef,
) (generationcodec.FileRef, error) {
	metadata := state.Metadata()
	if id == 0 || metadata.Config.Dimensions <= 0 {
		return generationcodec.FileRef{}, ErrCorrupt
	}
	if err := validateMatrixReferences(ctx, metadata, segments); err != nil {
		return generationcodec.FileRef{}, err
	}
	if err := validateSegmentRefs(segments); err != nil {
		return generationcodec.FileRef{}, err
	}
	layout, limits, checkpoints := o.layout, o.settings.limits, o.settings.checkpoints
	generationTemp, err := os.MkdirTemp(layout.generations, ".tmp-gen-")
	if err != nil {
		return generationcodec.FileRef{}, fmt.Errorf("semanticpersist: create generation temp: %w", err)
	}
	owned := true
	defer func() {
		if owned {
			_ = os.RemoveAll(generationTemp)
		}
	}()

	if err := checkpoints.before(ctx, checkpointWriteState); err != nil {
		return generationcodec.FileRef{}, err
	}
	sstaRef, err := writeFile(filepath.Join(generationTemp, storedMetadataFileName), func(writer io.Writer) (binio.FileRef, error) {
		return state.Write(ctx, writer)
	})
	if err != nil {
		return generationcodec.FileRef{}, err
	}
	if err := checkpoints.after(checkpointWriteState); err != nil {
		return generationcodec.FileRef{}, err
	}

	manifest := generationcodec.Manifest{GenerationID: id, MetadataRef: sstaRef, Segments: segments}
	if err := checkpoints.before(ctx, checkpointWriteManifest); err != nil {
		return generationcodec.FileRef{}, err
	}
	manifestData, manifestRef, err := generationcodec.EncodeManifest(manifest, limits.manifestConfig())
	if err != nil {
		return generationcodec.FileRef{}, mapFormatError(err)
	}
	if err := validateGenerationLoadBudget(uint64(len(manifestData)), manifest, metadata.Config.Dimensions, limits); err != nil {
		return generationcodec.FileRef{}, err
	}
	if err := fsio.WriteExclusiveFile(filepath.Join(generationTemp, storedManifestFileName), 0o600, func(writer io.Writer) error {
		return binio.WriteAll(writer, manifestData)
	}); err != nil {
		return generationcodec.FileRef{}, err
	}
	if err := checkpoints.after(checkpointWriteManifest); err != nil {
		return generationcodec.FileRef{}, err
	}

	if err := checkpoints.before(ctx, checkpointSyncGeneration); err != nil {
		return generationcodec.FileRef{}, err
	}
	if err := fsio.SyncDirectory(generationTemp); err != nil {
		return generationcodec.FileRef{}, err
	}
	if err := checkpoints.after(checkpointSyncGeneration); err != nil {
		return generationcodec.FileRef{}, err
	}
	finalPath := layout.generation(id)
	if _, err := os.Lstat(finalPath); err == nil {
		return generationcodec.FileRef{}, ErrGenerationExists
	} else if !errors.Is(err, os.ErrNotExist) {
		return generationcodec.FileRef{}, err
	}
	if err := checkpoints.before(ctx, checkpointRenameGeneration); err != nil {
		return generationcodec.FileRef{}, err
	}
	if err := os.Rename(generationTemp, finalPath); err != nil {
		return generationcodec.FileRef{}, fmt.Errorf("semanticpersist: install generation: %w", err)
	}
	owned = false
	if err := fsio.SyncDirectory(layout.generations); err != nil {
		return generationcodec.FileRef{}, err
	}
	if err := checkpoints.after(checkpointRenameGeneration); err != nil {
		return generationcodec.FileRef{}, err
	}
	return manifestRef, nil
}

func (o *operation) nextGenerationID() (uint64, error) {
	ids, err := o.generationIDs()
	if err != nil {
		return 0, err
	}
	var latest uint64
	for _, id := range ids {
		latest = max(latest, id)
	}
	if latest == math.MaxUint64 {
		return 0, ErrGenerationExhausted
	}
	return latest + 1, nil
}

func (o *operation) syncGeneration(manifest generationcodec.Manifest) error {
	l := o.layout
	paths := []string{l.metadata(manifest.GenerationID), l.manifest(manifest.GenerationID)}
	directories := []string{l.generation(manifest.GenerationID)}
	for _, segment := range manifest.Segments {
		path := l.segment(segment.SegmentDirName)
		paths = append(paths, filepath.Join(path, storedVectorsFileName), filepath.Join(path, storedGraphFileName))
		directories = append(directories, path)
	}
	for _, file := range paths {
		if err := mapPersistFSError(fsio.SyncRegularFile(file)); err != nil {
			return err
		}
	}
	for _, dir := range append(directories, l.segments, l.objects, l.generations, l.root) {
		if err := fsio.SyncDirectory(dir); err != nil {
			return err
		}
	}
	return nil
}

func (o *operation) generationIDs() ([]uint64, error) {
	entries, err := os.ReadDir(o.layout.generations)
	if err != nil {
		return nil, err
	}
	ids := make([]uint64, 0, len(entries))
	for _, entry := range entries {
		if id, ok := parseGenerationName(entry.Name()); ok {
			ids = append(ids, id)
		}
	}
	return ids, nil
}

// generationDescriptor contains a generation's decoded manifest and metadata, without
// loading the referenced segment objects.
type generationDescriptor struct {
	id          uint64
	manifest    generationcodec.Manifest
	manifestRef generationcodec.FileRef
	metadata    statecodec.IndexMetadata
}

// readGeneration checks wire files, budgets, and the metadata header. It does
// not open segment objects or validate domain rules that require scanning rows.
// readCurrentGeneration classifies a missing generation or manifest as corrupt;
// an explicit lookup leaves these errors as os.ErrNotExist.
func (o *operation) readGeneration(ctx context.Context, id uint64, expectedHash *[sha256.Size]byte) (generationDescriptor, error) {
	if err := ctx.Err(); err != nil {
		return generationDescriptor{}, err
	}
	layout, limits := o.layout, o.settings.limits
	generationPath := layout.generation(id)
	if err := validateDirectory(generationPath); err != nil {
		return generationDescriptor{}, err
	}
	manifestData, err := fsio.ReadRegularFile(layout.manifest(id), limits.MaxFileBytes)
	if err != nil {
		return generationDescriptor{}, mapPersistFSError(err)
	}
	hash := sha256.Sum256(manifestData)
	if expectedHash != nil && hash != *expectedHash {
		return generationDescriptor{}, ErrCorrupt
	}
	manifest, err := generationcodec.DecodeManifest(manifestData, limits.manifestConfig())
	if err != nil {
		return generationDescriptor{}, mapFormatError(err)
	}
	if manifest.GenerationID != id {
		return generationDescriptor{}, ErrCorrupt
	}
	if err := validateSegmentRefs(manifest.Segments); err != nil {
		return generationDescriptor{}, err
	}
	if err := validateGenerationLoadBudget(uint64(len(manifestData)), manifest, 0, limits); err != nil {
		return generationDescriptor{}, err
	}
	metadata, err := readFile(layout.metadata(id), manifest.MetadataRef, limits.MaxFileBytes, func(reader io.Reader) (statecodec.IndexMetadata, error) {
		return statecodec.ReadState(ctx, reader, manifest.MetadataRef, limits.stateConfig())
	})
	if err != nil {
		return generationDescriptor{}, mapFormatError(err)
	}
	generation := generationDescriptor{
		id:          id,
		manifest:    manifest,
		manifestRef: generationcodec.FileRef{Size: uint64(len(manifestData)), SHA256: hash},
		metadata:    metadata,
	}
	if err := index.ValidateMetadataHeader(metadata.IndexMetadata); err != nil {
		return generationDescriptor{}, mapDomainError(err)
	}
	if err := o.validateReferences(ctx, generation); err != nil {
		return generationDescriptor{}, err
	}
	return generation, nil
}
