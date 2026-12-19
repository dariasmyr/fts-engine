package index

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
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/manifestcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/statecodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/storage"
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
	state statecodec.Prepared[*storedState],
	segments []manifestcodec.SegmentRef,
) (binio.FileRef, error) {
	metadata := state.Metadata().indexMetadata
	if id == 0 || metadata.Config.Dimensions <= 0 {
		return binio.FileRef{}, ErrCorrupt
	}
	if err := validateVectorFileSizes(ctx, metadata, segments); err != nil {
		return binio.FileRef{}, err
	}
	if err := validateSegmentRefs(segments); err != nil {
		return binio.FileRef{}, err
	}

	tempDir, err := os.MkdirTemp(d.layout.Generations, ".tmp-gen-")
	if err != nil {
		return binio.FileRef{}, fmt.Errorf("semantic/persistence: create generation temp: %w", err)
	}
	renamed := false
	defer func() {
		if !renamed {
			_ = os.RemoveAll(tempDir)
		}
	}()

	metadataRef, err := d.writeMetadata(ctx, filepath.Join(tempDir, storage.MetadataFileName), state)
	if err != nil {
		return binio.FileRef{}, err
	}
	manifest := manifestcodec.Manifest{
		GenerationID: id, MetadataRef: metadataRef, Segments: segments,
		ParentGenerationID: parent.ID, ParentManifestHash: parent.ManifestHash,
	}
	manifestRef, err := d.writeManifest(ctx, filepath.Join(tempDir, storage.ManifestFileName), manifest, metadata.Config.Dimensions)
	if err != nil {
		return binio.FileRef{}, err
	}
	if err := d.checkpoints.before(ctx, checkpointSyncGeneration); err != nil {
		return binio.FileRef{}, err
	}
	if err := fsio.SyncDirectory(tempDir); err != nil {
		return binio.FileRef{}, err
	}
	if err := d.checkpoints.after(checkpointSyncGeneration); err != nil {
		return binio.FileRef{}, err
	}
	generationDir := d.layout.Generation(id)
	if _, err := os.Lstat(generationDir); err == nil {
		return binio.FileRef{}, ErrGenerationExists
	} else if !errors.Is(err, os.ErrNotExist) {
		return binio.FileRef{}, err
	}
	if err := d.checkpoints.before(ctx, checkpointRenameGeneration); err != nil {
		return binio.FileRef{}, err
	}
	if err := os.Rename(tempDir, generationDir); err != nil {
		return binio.FileRef{}, fmt.Errorf("semantic/persistence: install generation: %w", err)
	}
	renamed = true
	if err := fsio.SyncDirectory(d.layout.Generations); err != nil {
		return binio.FileRef{}, err
	}
	if err := d.checkpoints.after(checkpointRenameGeneration); err != nil {
		return binio.FileRef{}, err
	}
	return manifestRef, nil
}

func (d *lockedDirectory) writeMetadata(ctx context.Context, path string, state statecodec.Prepared[*storedState]) (binio.FileRef, error) {
	if err := d.checkpoints.before(ctx, checkpointWriteState); err != nil {
		return binio.FileRef{}, err
	}
	metadataRef, err := storage.WriteFile(path, func(writer io.Writer) (binio.FileRef, error) {
		return state.Write(ctx, writer)
	})
	if err != nil {
		return binio.FileRef{}, mapFormatError(err)
	}
	if err := d.checkpoints.after(checkpointWriteState); err != nil {
		return binio.FileRef{}, err
	}

	return metadataRef, nil
}

func (d *lockedDirectory) writeManifest(ctx context.Context, path string, manifest manifestcodec.Manifest, dimensions int) (binio.FileRef, error) {
	if err := d.checkpoints.before(ctx, checkpointWriteManifest); err != nil {
		return binio.FileRef{}, err
	}
	manifestData, manifestRef, err := manifestcodec.Encode(manifest, d.limits.manifestConfig())
	if err != nil {
		return binio.FileRef{}, mapFormatError(err)
	}
	if err := validateGenerationLoadBudget(uint64(len(manifestData)), manifest, dimensions, d.limits); err != nil {
		return binio.FileRef{}, err
	}
	if err := fsio.WriteExclusiveFile(path, 0o600, func(writer io.Writer) error {
		return binio.WriteAll(writer, manifestData)
	}); err != nil {
		return binio.FileRef{}, err
	}
	if err := d.checkpoints.after(checkpointWriteManifest); err != nil {
		return binio.FileRef{}, err
	}
	return manifestRef, nil
}

func (d *lockedDirectory) nextGenerationID() (uint64, error) {
	ids, err := d.layout.GenerationIDs()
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
		path := d.layout.Segment(segment.SegmentDirName)
		for _, name := range []string{storage.VectorsFileName, storage.GraphFileName} {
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
	for _, file := range []string{l.Metadata(id), l.Manifest(id)} {
		if err := mapPersistFSError(fsio.SyncRegularFile(file)); err != nil {
			return err
		}
	}
	if err := fsio.SyncDirectory(l.Generation(id)); err != nil {
		return err
	}
	return d.syncLayout(ctx)
}

// storedGeneration contains a generation's decoded manifest and metadata, without
// loading the referenced segment objects.
type storedGeneration struct {
	manifest    manifestcodec.Manifest
	manifestRef binio.FileRef
	metadata    storedState
}

// readGeneration reads manifest.bin by generation ID, then reads index-metadata.bin
// using the manifest's file reference. It checks budgets and the metadata header. It does
// not open segment objects or validate domain rules that require scanning rows.
// readCurrentGeneration classifies a missing generation or manifest as corrupt;
// an explicit lookup leaves these errors as os.ErrNotExist.
func readGeneration(ctx context.Context, layout storage.Layout, limits Limits, id uint64) (storedGeneration, error) {
	data, ref, err := layout.ReadManifest(ctx, id, limits.MaxFileBytes)
	if err != nil {
		return storedGeneration{}, mapPersistFSError(err)
	}
	return readGenerationFromManifest(ctx, layout, limits, id, data, ref)
}

func readGenerationFromManifest(ctx context.Context, layout storage.Layout, limits Limits, id uint64, data []byte, manifestRef binio.FileRef) (storedGeneration, error) {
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
	metadata, err := storage.ReadFile(layout.Metadata(id), manifest.MetadataRef, limits.MaxFileBytes, func(reader io.Reader) (storedState, error) {
		var state storedState
		err := statecodec.Read(ctx, reader, manifest.MetadataRef, limits.stateConfig(), &state)
		return state, err
	})
	if err != nil {
		return storedGeneration{}, mapReferencedReadError(err)
	}
	generation := storedGeneration{
		manifest:    manifest,
		manifestRef: manifestRef,
		metadata:    metadata,
	}
	if err := validateMetadataHeader(metadata.indexMetadata); err != nil {
		return storedGeneration{}, mapDomainError(err)
	}
	if err := validateReferences(ctx, generation, baseBytes, limits); err != nil {
		return storedGeneration{}, err
	}
	return generation, nil
}
