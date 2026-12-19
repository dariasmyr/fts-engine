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

// Generation identifies an immutable index state on disk. Its directory contains
// two files: index-metadata.bin holds the logical index state, and manifest.bin
// references that metadata and the segment objects in objects/segments/.
// Generations can share those objects, which hold the vectors and HNSW graphs.
type Generation struct {
	ID uint64
	// ManifestHash distinguishes snapshots when a numeric ID is reused.
	ManifestHash [sha256.Size]byte
}

func (g storedGeneration) locator() Generation {
	return Generation{ID: g.manifest.GenerationID, ManifestHash: g.manifestRef.SHA256}
}

// writeGeneration creates generations/<id> for segments already on disk.
// It returns the manifest reference the caller uses to publish CURRENT.
// An existing generation is never overwritten.
func (d *lockedDirectory) writeGeneration(
	ctx context.Context,
	id uint64,
	parent Generation,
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

	tempDir, err := os.MkdirTemp(d.layout.generations, ".tmp-gen-")
	if err != nil {
		return manifestcodec.FileRef{}, fmt.Errorf("semantic/persistence: create generation temp: %w", err)
	}
	renamed := false
	defer func() {
		if !renamed {
			_ = os.RemoveAll(tempDir)
		}
	}()

	metadataRef, err := d.writeMetadata(ctx, filepath.Join(tempDir, storedMetadataFileName), state)
	if err != nil {
		return manifestcodec.FileRef{}, err
	}
	manifest := manifestcodec.Manifest{
		GenerationID: id, MetadataRef: metadataRef, Segments: segments,
		ParentGenerationID: parent.ID, ParentManifestHash: parent.ManifestHash,
	}
	manifestRef, err := d.writeManifest(ctx, filepath.Join(tempDir, storedManifestFileName), manifest, metadata.Config.Dimensions)
	if err != nil {
		return manifestcodec.FileRef{}, err
	}
	if err := d.checkpoints.before(ctx, checkpointSyncGeneration); err != nil {
		return manifestcodec.FileRef{}, err
	}
	if err := fsio.SyncDirectory(tempDir); err != nil {
		return manifestcodec.FileRef{}, err
	}
	if err := d.checkpoints.after(checkpointSyncGeneration); err != nil {
		return manifestcodec.FileRef{}, err
	}
	generationDir := d.layout.generation(id)
	if _, err := os.Lstat(generationDir); err == nil {
		return manifestcodec.FileRef{}, ErrGenerationExists
	} else if !errors.Is(err, os.ErrNotExist) {
		return manifestcodec.FileRef{}, err
	}
	if err := d.checkpoints.before(ctx, checkpointRenameGeneration); err != nil {
		return manifestcodec.FileRef{}, err
	}
	if err := os.Rename(tempDir, generationDir); err != nil {
		return manifestcodec.FileRef{}, fmt.Errorf("semantic/persistence: install generation: %w", err)
	}
	renamed = true
	if err := fsio.SyncDirectory(d.layout.generations); err != nil {
		return manifestcodec.FileRef{}, err
	}
	if err := d.checkpoints.after(checkpointRenameGeneration); err != nil {
		return manifestcodec.FileRef{}, err
	}
	return manifestRef, nil
}

func (d *lockedDirectory) writeMetadata(ctx context.Context, path string, state statecodec.PreparedState) (manifestcodec.FileRef, error) {
	if err := d.checkpoints.before(ctx, checkpointWriteState); err != nil {
		return manifestcodec.FileRef{}, err
	}
	metadataRef, err := writeFile(path, func(writer io.Writer) (binio.FileRef, error) {
		return state.Write(ctx, writer)
	})
	if err != nil {
		return manifestcodec.FileRef{}, err
	}
	if err := d.checkpoints.after(checkpointWriteState); err != nil {
		return manifestcodec.FileRef{}, err
	}

	return metadataRef, nil
}

func (d *lockedDirectory) writeManifest(ctx context.Context, path string, manifest manifestcodec.Manifest, dimensions int) (manifestcodec.FileRef, error) {
	if err := d.checkpoints.before(ctx, checkpointWriteManifest); err != nil {
		return manifestcodec.FileRef{}, err
	}
	manifestData, manifestRef, err := manifestcodec.Encode(manifest, d.limits.manifestConfig())
	if err != nil {
		return manifestcodec.FileRef{}, mapFormatError(err)
	}
	if err := validateGenerationLoadBudget(uint64(len(manifestData)), manifest, dimensions, d.limits); err != nil {
		return manifestcodec.FileRef{}, err
	}
	if err := fsio.WriteExclusiveFile(path, 0o600, func(writer io.Writer) error {
		return binio.WriteAll(writer, manifestData)
	}); err != nil {
		return manifestcodec.FileRef{}, err
	}
	if err := d.checkpoints.after(checkpointWriteManifest); err != nil {
		return manifestcodec.FileRef{}, err
	}
	return manifestRef, nil
}

func (d *lockedDirectory) nextGenerationID() (uint64, error) {
	ids, err := generationIDs(d.layout)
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

// syncSegments follows successful snapshot validation. Prune instead syncs
// each distinct segment while verifying its file references.
func (d *lockedDirectory) syncSegments(ctx context.Context, manifest manifestcodec.Manifest) error {
	for _, segment := range manifest.Segments {
		if err := ctx.Err(); err != nil {
			return err
		}
		path := d.layout.segment(segment.SegmentDirName)
		for _, name := range []string{storedVectorsFileName, storedGraphFileName} {
			if err := mapPersistFSError(fsio.SyncRegularFile(filepath.Join(path, name))); err != nil {
				return err
			}
		}
		if err := fsio.SyncDirectory(path); err != nil {
			return err
		}
	}
	return nil
}

func (d *lockedDirectory) syncGeneration(ctx context.Context, id uint64) error {
	l := d.layout
	for _, file := range []string{l.metadata(id), l.manifest(id)} {
		if err := mapPersistFSError(fsio.SyncRegularFile(file)); err != nil {
			return err
		}
	}
	if err := fsio.SyncDirectory(l.generation(id)); err != nil {
		return err
	}
	return d.syncLayout(ctx)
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

// readGeneration reads manifest.bin by generation ID, then reads index-metadata.bin
// using the manifest's file reference. It checks budgets and the metadata header. It does
// not open segment objects or validate domain rules that require scanning rows.
// readCurrentGeneration classifies a missing generation or manifest as corrupt;
// an explicit lookup leaves these errors as os.ErrNotExist.
func readGeneration(ctx context.Context, layout layout, limits Limits, id uint64) (storedGeneration, error) {
	data, ref, err := readManifest(ctx, layout, limits, id)
	if err != nil {
		return storedGeneration{}, err
	}
	return readGenerationFromManifest(ctx, layout, limits, id, data, ref)
}

func readManifest(ctx context.Context, layout layout, limits Limits, id uint64) ([]byte, manifestcodec.FileRef, error) {
	if err := ctx.Err(); err != nil {
		return nil, manifestcodec.FileRef{}, err
	}
	if err := validateDirectory(layout.generation(id)); err != nil {
		return nil, manifestcodec.FileRef{}, err
	}
	data, err := fsio.ReadRegularFile(layout.manifest(id), limits.MaxFileBytes)
	if err != nil {
		return nil, manifestcodec.FileRef{}, mapPersistFSError(err)
	}
	return data, manifestcodec.FileRef{Size: uint64(len(data)), SHA256: sha256.Sum256(data)}, nil
}

func readGenerationFromManifest(ctx context.Context, layout layout, limits Limits, id uint64, data []byte, manifestRef manifestcodec.FileRef) (storedGeneration, error) {
	manifest, err := manifestcodec.Decode(data, limits.manifestConfig())
	if err != nil {
		return storedGeneration{}, mapFormatError(err)
	}
	if manifest.GenerationID != id {
		return storedGeneration{}, ErrCorrupt
	}
	if err := validateSegmentRefs(manifest.Segments); err != nil {
		return storedGeneration{}, err
	}
	baseBytes, err := estimateLoadBytes(manifestRef.Size, manifest, limits)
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
		manifestRef: manifestRef,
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
