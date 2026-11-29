package generationstore

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"

	"github.com/dariasmyr/fts-engine/v2/internal/persistfs"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/ssta"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage/internal/files"
)

// EncodeMetadata prepares SSTA bytes and their reference without touching the store.
func EncodeMetadata(metadata ssta.IndexState, limits files.Limits) ([]byte, generationformat.FileRef, error) {
	data, ref, err := ssta.EncodeState(metadata, sstaConfig(limits))
	return data, ref, files.MapFormatError(err)
}

func (s Files) Write(
	ctx context.Context,
	id uint64,
	sstaBytes []byte,
	sstaRef generationformat.FileRef,
	metadata index.IndexMetadata,
	segments []generationformat.SegmentRef,
) (generationformat.FileRef, error) {
	if id == 0 || metadata.Config.Dimensions <= 0 ||
		sstaRef.Size != uint64(len(sstaBytes)) || sstaRef.SHA256 != sha256.Sum256(sstaBytes) {
		return generationformat.FileRef{}, files.ErrCorrupt
	}
	if err := validateMatrixReferences(ctx, metadata, segments); err != nil {
		return generationformat.FileRef{}, err
	}
	manifestPreview := generationformat.Manifest{GenerationID: id, Segments: segments}
	if err := validateManifestObjectRefs(manifestPreview); err != nil {
		return generationformat.FileRef{}, err
	}
	generationTemp, err := os.MkdirTemp(s.layout.Generations, ".tmp-gen-")
	if err != nil {
		return generationformat.FileRef{}, fmt.Errorf("semanticpersist: create generation temp: %w", err)
	}
	owned := true
	defer func() {
		if owned {
			_ = os.RemoveAll(generationTemp)
		}
	}()

	if err := s.checkpoints.Before(ctx, files.CheckpointWriteState); err != nil {
		return generationformat.FileRef{}, err
	}
	if err := files.WriteDataFile(filepath.Join(generationTemp, files.MetadataFileName), sstaBytes); err != nil {
		return generationformat.FileRef{}, err
	}
	if err := s.checkpoints.After(files.CheckpointWriteState); err != nil {
		return generationformat.FileRef{}, err
	}

	manifest := generationformat.Manifest{GenerationID: id, MetadataRef: sstaRef, Segments: segments}
	if err := s.checkpoints.Before(ctx, files.CheckpointWriteManifest); err != nil {
		return generationformat.FileRef{}, err
	}
	manifestData, manifestRef, err := generationformat.EncodeManifest(manifest, s.limits.ManifestConfig())
	if err != nil {
		return generationformat.FileRef{}, files.MapFormatError(err)
	}
	if err := validateOpenReferences(uint64(len(manifestData)), manifest, metadata.Config.Dimensions, s.limits); err != nil {
		return generationformat.FileRef{}, err
	}
	if err := files.WriteDataFile(filepath.Join(generationTemp, files.ManifestFileName), manifestData); err != nil {
		return generationformat.FileRef{}, err
	}
	if err := s.checkpoints.After(files.CheckpointWriteManifest); err != nil {
		return generationformat.FileRef{}, err
	}

	if err := s.checkpoints.Before(ctx, files.CheckpointSyncGeneration); err != nil {
		return generationformat.FileRef{}, err
	}
	if err := persistfs.SyncDirectory(generationTemp); err != nil {
		return generationformat.FileRef{}, err
	}
	if err := s.checkpoints.After(files.CheckpointSyncGeneration); err != nil {
		return generationformat.FileRef{}, err
	}
	finalPath := s.layout.Generation(id)
	if _, err := os.Lstat(finalPath); err == nil {
		return generationformat.FileRef{}, files.ErrGenerationExists
	} else if !errors.Is(err, os.ErrNotExist) {
		return generationformat.FileRef{}, err
	}
	if err := s.checkpoints.Before(ctx, files.CheckpointRenameGeneration); err != nil {
		return generationformat.FileRef{}, err
	}
	if err := os.Rename(generationTemp, finalPath); err != nil {
		return generationformat.FileRef{}, fmt.Errorf("semanticpersist: install generation: %w", err)
	}
	owned = false
	if err := persistfs.SyncDirectory(s.layout.Generations); err != nil {
		return generationformat.FileRef{}, err
	}
	if err := s.checkpoints.After(files.CheckpointRenameGeneration); err != nil {
		return generationformat.FileRef{}, err
	}
	return manifestRef, nil
}

func NextID(l files.Layout) (uint64, error) {
	ids, err := IDs(l)
	if err != nil {
		return 0, err
	}
	var latest uint64
	for _, id := range ids {
		latest = max(latest, id)
	}
	if latest == math.MaxUint64 {
		return 0, files.ErrGenerationExhausted
	}
	return latest + 1, nil
}

func SyncSaved(l files.Layout, manifest generationformat.Manifest) error {
	paths := []string{l.Metadata(manifest.GenerationID), l.Manifest(manifest.GenerationID)}
	directories := []string{l.Generation(manifest.GenerationID)}
	for _, segment := range manifest.Segments {
		path := l.Segment(segment.ObjectID)
		paths = append(paths, filepath.Join(path, files.VectorsFileName), filepath.Join(path, files.GraphFileName))
		directories = append(directories, path)
	}
	for _, file := range paths {
		if err := files.MapPersistFSError(persistfs.SyncRegularFile(file), files.ErrCorrupt); err != nil {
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

func IDs(l files.Layout) ([]uint64, error) {
	entries, err := os.ReadDir(l.Generations)
	if err != nil {
		return nil, err
	}
	ids := make([]uint64, 0, len(entries))
	for _, entry := range entries {
		if id, ok := files.ParseGenerationName(entry.Name()); ok {
			ids = append(ids, id)
		}
	}
	return ids, nil
}
