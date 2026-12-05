package persistence

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/internal/fsio"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence/internal/currentcodec"
)

type layoutMode uint8

const (
	requireExisting layoutMode = iota
	createIfMissing
)

// lockedDirectory provides access to the persistence directory while its exclusive lock is held.
type lockedDirectory struct {
	limits          Limits
	layout          layout
	checkpoints     checkpoints
	rootCreated     bool
	currentReplaced bool // Set after renaming CURRENT, before syncing the directory.
}

// withLockedDirectory runs a callback with a verified layout and exclusive lock.
// settings must already be normalized so callers can validate before file I/O.
func withLockedDirectory[T any](
	dst string,
	mode layoutMode,
	settings settings,
	run func(*lockedDirectory) (T, error),
) (result T, err error) {
	if dst == "" || run == nil {
		return result, ErrCorrupt
	}

	l := newLayout(dst)
	rootCreated := false
	switch mode {
	case requireExisting:
		err = l.validate()
	case createIfMissing:
		rootCreated, err = l.prepareLayout()
	default:
		err = ErrCorrupt
	}
	if err != nil {
		return result, err
	}

	lock, err := acquireOperationLock(l.lock)
	if err != nil {
		return result, err
	}
	operation := &lockedDirectory{layout: l, limits: settings.limits, checkpoints: settings.checkpoints, rootCreated: rootCreated}
	defer func() {
		err = operation.release(lock, err)
	}()

	if err := l.validate(); err != nil {
		return result, err
	}
	return run(operation)
}

func (o *lockedDirectory) release(lock io.Closer, operationErr error) error {
	closeErr := lock.Close()
	if closeErr == nil {
		closeErr = o.checkpoints.after(checkpointCloseLock)
	}
	if closeErr != nil && o.currentReplaced && !errors.Is(operationErr, ErrIndeterminate) {
		closeErr = indeterminateError(closeErr)
	}
	return errors.Join(operationErr, closeErr)
}

func acquireOperationLock(path string) (*fsio.FileLock, error) {
	// Keep the former linux || darwin || freebsd build constraints, including Go's Linux and Darwin targets Android and iOS.
	switch runtime.GOOS {
	case "linux", "android", "darwin", "ios", "freebsd":
	default:
		return nil, ErrLockUnsupported
	}
	lock, acquired, err := fsio.AcquireFileLock(path, fsio.LockOptions{
		NonBlocking: true, Create: true, RejectSymlink: true,
	})
	if errors.Is(err, fsio.ErrSymlink) {
		return nil, ErrSymlink
	}
	if err != nil {
		return nil, err
	}
	if !acquired {
		return nil, ErrLocked
	}
	return lock, nil
}

func (operation *lockedDirectory) setCurrentGeneration(ctx context.Context, id uint64) error {
	candidate, err := readGeneration(ctx, operation.layout, operation.limits, id, nil)
	if err != nil {
		return err
	}

	current, err := readCurrentGeneration(ctx, operation.layout, operation.limits)
	if err == nil {
		if err := index.ValidateMetadata(ctx, current.metadata.IndexMetadata); err != nil {
			return mapDomainError(err)
		}
		if err := checkSameIndex(current.metadata, candidate.metadata.ID, candidate.metadata.Config, candidate.metadata.Pipeline); err != nil {
			return err
		}
	} else if !errors.Is(err, ErrCurrentMissing) {
		return err
	}

	snapshot, err := loadSnapshot(ctx, operation.layout, operation.limits, candidate)
	if err != nil {
		return err
	}
	if _, err := index.Restore(ctx, snapshot); err != nil {
		return mapDomainError(err)
	}
	if err := syncGeneration(operation.layout, candidate.manifest); err != nil {
		return err
	}
	return operation.replaceCurrent(ctx, currentcodec.Current{
		GenerationID: id,
		ManifestHash: candidate.manifestRef.SHA256,
	})
}

func (o *lockedDirectory) publishCurrent(ctx context.Context, current currentcodec.Current) error {
	return o.writeCurrent(ctx, current, ".tmp-current-", o.checkpoints)
}

// replaceCurrent is the recovery path. It shares the commit point and sync protocol
// with save but does not run the save fault checkpoints.
func (o *lockedDirectory) replaceCurrent(ctx context.Context, current currentcodec.Current) error {
	return o.writeCurrent(ctx, current, ".tmp-current-replace-", checkpoints{})
}

func (o *lockedDirectory) writeCurrent(ctx context.Context, current currentcodec.Current, tempPrefix string, checkpoints checkpoints) error {
	layout := o.layout
	if err := checkpoints.before(ctx, checkpointWriteCurrent); err != nil {
		return err
	}
	data, err := currentcodec.Encode(current, o.limits.recordLimits())
	if err != nil {
		return mapFormatError(err)
	}
	name, err := fsio.WriteTempFile(layout.root, tempPrefix, fsio.TempFileOptions{Sync: true}, func(writer io.Writer) error {
		return binio.WriteAll(writer, data)
	})
	if err != nil {
		return err
	}
	defer os.Remove(name)
	if err := checkpoints.after(checkpointWriteCurrent); err != nil {
		return err
	}
	if err := checkpoints.before(ctx, checkpointReplaceCurrent); err != nil {
		return err
	}
	// An operation can only be opened on platforms where we support locking
	// and same-directory atomic rename: Linux, macOS, and FreeBSD.
	if err := os.Rename(name, layout.current); err != nil {
		return fmt.Errorf("semantic/persistence: replace CURRENT: %w", err)
	}
	o.currentReplaced = true
	if err := checkpoints.after(checkpointReplaceCurrent); err != nil {
		return indeterminateError(err)
	}
	if err := checkpoints.before(context.Background(), checkpointSyncRoot); err != nil {
		return indeterminateError(err)
	}
	if err := fsio.SyncDirectory(layout.root); err != nil {
		return indeterminateError(err)
	}
	if err := checkpoints.after(checkpointSyncRoot); err != nil {
		return indeterminateError(err)
	}
	return nil
}
