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
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence/internal/manifestcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence/internal/statecodec"
)

// Generation identifies one persistence generation.
type Generation struct{ ID uint64 }

func installGeneration(
	ctx context.Context,
	layout layout, limits Limits, checkpoints checkpoints, id uint64,
	state statecodec.PreparedState,
	segments []manifestcodec.SegmentRef,
) (manifestcodec.FileRef, error) {
	metadata := state.Metadata()
	if id == 0 || metadata.Config.Dimensions <= 0 {
		return manifestcodec.FileRef{}, ErrCorrupt
	}
	if err := validateVectorFileSizes(ctx, metadata, segments); err != nil {
		return manifestcodec.FileRef{}, err
	}
	if err := validateSegmentRefs(segments); err != nil {
		return manifestcodec.FileRef{}, err
	}

	generationTemp, err := os.MkdirTemp(layout.generations, ".tmp-gen-")
	if err != nil {
		return manifestcodec.FileRef{}, fmt.Errorf("semantic/persistence: create generation temp: %w", err)
	}
	owned := true
	defer func() {
		if owned {
			_ = os.RemoveAll(generationTemp)
		}
	}()

	if err := checkpoints.before(ctx, checkpointWriteState); err != nil {
		return manifestcodec.FileRef{}, err
	}
	sstaRef, err := writeFile(filepath.Join(generationTemp, storedMetadataFileName), func(writer io.Writer) (binio.FileRef, error) {
		return state.Write(ctx, writer)
	})
	if err != nil {
		return manifestcodec.FileRef{}, err
	}
	if err := checkpoints.after(checkpointWriteState); err != nil {
		return manifestcodec.FileRef{}, err
	}

	manifest := manifestcodec.Manifest{GenerationID: id, MetadataRef: sstaRef, Segments: segments}
	if err := checkpoints.before(ctx, checkpointWriteManifest); err != nil {
		return manifestcodec.FileRef{}, err
	}
	manifestData, manifestRef, err := manifestcodec.Encode(manifest, limits.manifestConfig())
	if err != nil {
		return manifestcodec.FileRef{}, mapFormatError(err)
	}
	if err := validateGenerationLoadBudget(uint64(len(manifestData)), manifest, metadata.Config.Dimensions, limits); err != nil {
		return manifestcodec.FileRef{}, err
	}
	if err := fsio.WriteExclusiveFile(filepath.Join(generationTemp, storedManifestFileName), 0o600, func(writer io.Writer) error {
		return binio.WriteAll(writer, manifestData)
	}); err != nil {
		return manifestcodec.FileRef{}, err
	}
	if err := checkpoints.after(checkpointWriteManifest); err != nil {
		return manifestcodec.FileRef{}, err
	}

	if err := checkpoints.before(ctx, checkpointSyncGeneration); err != nil {
		return manifestcodec.FileRef{}, err
	}
	if err := fsio.SyncDirectory(generationTemp); err != nil {
		return manifestcodec.FileRef{}, err
	}
	if err := checkpoints.after(checkpointSyncGeneration); err != nil {
		return manifestcodec.FileRef{}, err
	}
	finalPath := layout.generation(id)
	if _, err := os.Lstat(finalPath); err == nil {
		return manifestcodec.FileRef{}, ErrGenerationExists
	} else if !errors.Is(err, os.ErrNotExist) {
		return manifestcodec.FileRef{}, err
	}
	if err := checkpoints.before(ctx, checkpointRenameGeneration); err != nil {
		return manifestcodec.FileRef{}, err
	}
	if err := os.Rename(generationTemp, finalPath); err != nil {
		return manifestcodec.FileRef{}, fmt.Errorf("semantic/persistence: install generation: %w", err)
	}
	owned = false
	if err := fsio.SyncDirectory(layout.generations); err != nil {
		return manifestcodec.FileRef{}, err
	}
	if err := checkpoints.after(checkpointRenameGeneration); err != nil {
		return manifestcodec.FileRef{}, err
	}
	return manifestRef, nil
}

func nextGenerationID(layout layout) (uint64, error) {
	ids, err := generationIDs(layout)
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

func syncGeneration(layout layout, manifest manifestcodec.Manifest) error {
	l := layout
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

func generationIDs(layout layout) ([]uint64, error) {
	entries, err := os.ReadDir(layout.generations)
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

// storedGeneration contains a generation's decoded manifest and metadata, without
// loading the referenced segment objects.
type storedGeneration struct {
	manifest    manifestcodec.Manifest
	manifestRef manifestcodec.FileRef
	metadata    statecodec.State
}

// readGeneration checks wire files, budgets, and the metadata header. It does
// not open segment objects or validate domain rules that require scanning rows.
// readCurrentGeneration classifies a missing generation or manifest as corrupt;
// an explicit lookup leaves these errors as os.ErrNotExist.
func readGeneration(ctx context.Context, layout layout, limits Limits, id uint64, expectedHash *[sha256.Size]byte) (storedGeneration, error) {
	if err := ctx.Err(); err != nil {
		return storedGeneration{}, err
	}

	generationPath := layout.generation(id)
	if err := validateDirectory(generationPath); err != nil {
		return storedGeneration{}, err
	}
	manifestData, err := fsio.ReadRegularFile(layout.manifest(id), limits.MaxFileBytes)
	if err != nil {
		return storedGeneration{}, mapPersistFSError(err)
	}
	hash := sha256.Sum256(manifestData)
	if expectedHash != nil && hash != *expectedHash {
		return storedGeneration{}, ErrCorrupt
	}
	manifest, err := manifestcodec.Decode(manifestData, limits.manifestConfig())
	if err != nil {
		return storedGeneration{}, mapFormatError(err)
	}
	if manifest.GenerationID != id {
		return storedGeneration{}, ErrCorrupt
	}
	if err := validateSegmentRefs(manifest.Segments); err != nil {
		return storedGeneration{}, err
	}
	baseBytes, err := estimateLoadBytes(uint64(len(manifestData)), manifest, limits)
	if err != nil {
		return storedGeneration{}, err
	}
	metadata, err := readFile(layout.metadata(id), manifest.MetadataRef, limits.MaxFileBytes, func(reader io.Reader) (statecodec.State, error) {
		return statecodec.ReadState(ctx, reader, manifest.MetadataRef, limits.stateConfig())
	})
	if err != nil {
		return storedGeneration{}, mapFormatError(err)
	}
	generation := storedGeneration{
		manifest:    manifest,
		manifestRef: manifestcodec.FileRef{Size: uint64(len(manifestData)), SHA256: hash},
		metadata:    metadata,
	}
	if err := index.ValidateMetadataHeader(metadata.IndexMetadata); err != nil {
		return storedGeneration{}, mapDomainError(err)
	}
	if err := validateReferences(ctx, generation, baseBytes, limits); err != nil {
		return storedGeneration{}, err
	}
	return generation, nil
}
