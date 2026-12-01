package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"

	"github.com/dariasmyr/fts-engine/v2/internal/format"
	"github.com/dariasmyr/fts-engine/v2/internal/persistfs"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/ssta"
)

func (o *Operation) InstallGeneration(
	ctx context.Context,
	id uint64,
	state ssta.PreparedState,
	segments []generationformat.SegmentRef,
) (generationformat.FileRef, error) {
	metadata := state.Metadata()
	if id == 0 || metadata.Config.Dimensions <= 0 {
		return generationformat.FileRef{}, ErrCorrupt
	}
	if err := validateMatrixReferences(ctx, metadata, segments); err != nil {
		return generationformat.FileRef{}, err
	}
	manifestPreview := generationformat.Manifest{GenerationID: id, Segments: segments}
	if err := validateManifestObjectRefs(manifestPreview); err != nil {
		return generationformat.FileRef{}, err
	}
	layout, limits, checkpoints := o.layout, o.settings.Limits, o.settings.Checkpoints
	generationTemp, err := os.MkdirTemp(layout.Generations, ".tmp-gen-")
	if err != nil {
		return generationformat.FileRef{}, fmt.Errorf("semanticpersist: create generation temp: %w", err)
	}
	owned := true
	defer func() {
		if owned {
			_ = os.RemoveAll(generationTemp)
		}
	}()

	if err := checkpoints.Before(ctx, CheckpointWriteState); err != nil {
		return generationformat.FileRef{}, err
	}
	sstaRef, err := writeFile(filepath.Join(generationTemp, MetadataFileName), func(writer io.Writer) (format.FileRef, error) {
		return state.Write(ctx, writer)
	})
	if err != nil {
		return generationformat.FileRef{}, err
	}
	if err := checkpoints.After(CheckpointWriteState); err != nil {
		return generationformat.FileRef{}, err
	}

	manifest := generationformat.Manifest{GenerationID: id, MetadataRef: sstaRef, Segments: segments}
	if err := checkpoints.Before(ctx, CheckpointWriteManifest); err != nil {
		return generationformat.FileRef{}, err
	}
	manifestData, manifestRef, err := generationformat.EncodeManifest(manifest, limits.ManifestConfig())
	if err != nil {
		return generationformat.FileRef{}, MapFormatError(err)
	}
	if err := validateOpenReferences(uint64(len(manifestData)), manifest, metadata.Config.Dimensions, limits); err != nil {
		return generationformat.FileRef{}, err
	}
	if err := persistfs.WriteExclusiveFile(filepath.Join(generationTemp, ManifestFileName), 0o600, func(writer io.Writer) error {
		return format.WriteAll(writer, manifestData)
	}); err != nil {
		return generationformat.FileRef{}, err
	}
	if err := checkpoints.After(CheckpointWriteManifest); err != nil {
		return generationformat.FileRef{}, err
	}

	if err := checkpoints.Before(ctx, CheckpointSyncGeneration); err != nil {
		return generationformat.FileRef{}, err
	}
	if err := persistfs.SyncDirectory(generationTemp); err != nil {
		return generationformat.FileRef{}, err
	}
	if err := checkpoints.After(CheckpointSyncGeneration); err != nil {
		return generationformat.FileRef{}, err
	}
	finalPath := layout.Generation(id)
	if _, err := os.Lstat(finalPath); err == nil {
		return generationformat.FileRef{}, ErrGenerationExists
	} else if !errors.Is(err, os.ErrNotExist) {
		return generationformat.FileRef{}, err
	}
	if err := checkpoints.Before(ctx, CheckpointRenameGeneration); err != nil {
		return generationformat.FileRef{}, err
	}
	if err := os.Rename(generationTemp, finalPath); err != nil {
		return generationformat.FileRef{}, fmt.Errorf("semanticpersist: install generation: %w", err)
	}
	owned = false
	if err := persistfs.SyncDirectory(layout.Generations); err != nil {
		return generationformat.FileRef{}, err
	}
	if err := checkpoints.After(CheckpointRenameGeneration); err != nil {
		return generationformat.FileRef{}, err
	}
	return manifestRef, nil
}

func (o *Operation) NextGenerationID() (uint64, error) {
	ids, err := o.GenerationIDs()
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

func (o *Operation) SyncGeneration(manifest generationformat.Manifest) error {
	l := o.layout
	paths := []string{l.Metadata(manifest.GenerationID), l.Manifest(manifest.GenerationID)}
	directories := []string{l.Generation(manifest.GenerationID)}
	for _, segment := range manifest.Segments {
		path := l.Segment(segment.ObjectID)
		paths = append(paths, filepath.Join(path, VectorsFileName), filepath.Join(path, GraphFileName))
		directories = append(directories, path)
	}
	for _, file := range paths {
		if err := mapPersistFSError(persistfs.SyncRegularFile(file)); err != nil {
			return err
		}
	}
	for _, dir := range append(directories, l.Segments, l.Objects, l.Generations, l.Root) {
		if err := persistfs.SyncDirectory(dir); err != nil {
			return err
		}
	}
	return nil
}

func (o *Operation) GenerationIDs() ([]uint64, error) {
	entries, err := os.ReadDir(o.layout.Generations)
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
