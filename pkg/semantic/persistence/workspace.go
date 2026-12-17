package persistence

import (
	"context"
	"errors"
	"iter"
	"os"
	"sync"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

// Int8Workspace optionally captures canonical rows at publication. Use its
// Commit and Compact from the first commit when exact SVEC files are needed.
// The index itself can build, search, restore and compact entirely in memory.
type Int8Workspace struct {
	mu      sync.Mutex
	dir     string
	lineage index.IndexID
	current []workspaceSegment // physical order, hence increasing VectorIDs
}

type workspaceSegment struct {
	identity hnsw.Identity
	ids      []index.VectorID
	path     string
	ref      vector.FileRef
}

// NewInt8Workspace creates a private directory under parent (empty uses the system temp directory).
func NewInt8Workspace(parent string) (*Int8Workspace, error) {
	dir, err := os.MkdirTemp(parent, "semantic-int8-")
	if err != nil {
		return nil, err
	}
	return &Int8Workspace{dir: dir}, nil
}

// Close removes all captured files. It does not close or invalidate an index.
func (w *Int8Workspace) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.dir == "" {
		return nil
	}
	if err := os.RemoveAll(w.dir); err != nil {
		return err
	}
	w.dir = ""
	w.current = nil
	return nil
}

// Commit captures canonical rows before publishing the pending changes.
// next follows index.BeforePublish semantics; it must not re-enter this workspace.
func (w *Int8Workspace) Commit(ctx context.Context, idx *index.Index, next index.BeforePublish) error {
	return idx.Commit(ctx, w.capture(ctx, next))
}

// Compact preserves canonical rows for the selected live VectorIDs.
func (w *Int8Workspace) Compact(ctx context.Context, idx *index.Index, opts index.CompactOptions) (index.CompactionSelection, error) {
	opts.BeforePublish = w.capture(ctx, opts.BeforePublish)
	return idx.Compact(ctx, opts)
}

func (w *Int8Workspace) capture(ctx context.Context, next index.BeforePublish) index.BeforePublish {
	return func(s index.Snapshot) error {
		w.mu.Lock()
		defer w.mu.Unlock()
		if w.dir == "" {
			return os.ErrClosed
		}
		if s.Revision.Config.Representation != vector.Int8 {
			return ErrPersistenceModeMismatch
		}
		if w.lineage != (index.IndexID{}) && w.lineage != s.Revision.ID {
			return ErrIndexIdentityMismatch
		}
		spec, err := vector.NewSpec(s.Revision.Config.Dimensions)
		if err != nil {
			return err
		}
		added := make(map[index.VectorID]vector.Vector)
		for id, v := range s.AddedVectors() {
			added[id] = v
		}
		previous := make(map[hnsw.Identity]workspaceSegment, len(w.current))
		for _, old := range w.current {
			previous[old.identity] = old
		}
		var staged []string
		defer func() {
			for _, path := range staged {
				_ = os.Remove(path)
			}
		}()
		current := make([]workspaceSegment, 0, len(s.Segments))
		for _, seg := range s.Segments {
			if err := ctx.Err(); err != nil {
				return err
			}
			identity := seg.Index.Identity()
			if old, ok := previous[identity]; ok {
				current = append(current, old)
				continue
			}
			file, err := os.CreateTemp(w.dir, "*.svec")
			if err != nil {
				return err
			}
			staged = append(staged, file.Name())
			ids := make([]index.VectorID, len(seg.Rows))
			for i, row := range seg.Rows {
				ids[i] = row.VectorID
			}
			limits, err := workspaceLimits(spec, len(ids))
			if err != nil {
				_ = file.Close()
				return err
			}
			meta, writeErr := vector.WriteVectors(ctx, file, spec, len(ids), w.rows(ctx, spec, ids, added), limits)
			if err := errors.Join(writeErr, file.Close()); err != nil {
				return err
			}
			current = append(current, workspaceSegment{identity: identity, ids: ids, path: file.Name(), ref: meta.FileRef})
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if next != nil {
			if err := next(s); err != nil {
				return err
			}
		}
		w.lineage = s.Revision.ID
		w.current = current
		staged = nil
		return nil
	}
}

func workspaceLimits(spec vector.Spec, count int) (vector.FileLimits, error) {
	size, err := vector.FileSize(count, spec.Dimensions())
	if err != nil {
		return vector.FileLimits{}, err
	}
	return vector.FileLimits{MaxVectors: max(count, 1), MaxDimensions: spec.Dimensions(), MaxVectorBytes: max(1, size-vector.FileOverhead)}, nil
}

// A compacted segment contains old live IDs in order, followed by any newly
// allocated IDs. Stream each overlapping old SVEC, then consume the additions.
func (w *Int8Workspace) rows(ctx context.Context, spec vector.Spec, ids []index.VectorID, added map[index.VectorID]vector.Vector) iter.Seq2[vector.Vector, error] {
	return func(yield func(vector.Vector, error) bool) {
		i := 0
		for _, old := range w.current {
			if i == len(ids) {
				return
			}
			if len(old.ids) == 0 || old.ids[len(old.ids)-1] < ids[i] || old.ids[0] > ids[len(ids)-1] {
				continue
			}
			stopped := false
			err := old.scan(ctx, spec, func(ord vector.Ordinal, v vector.Vector) error {
				if int(ord) >= len(old.ids) {
					return ErrCorrupt
				}
				if i < len(ids) && old.ids[ord] == ids[i] {
					if !yield(v, nil) {
						stopped = true
						return context.Canceled
					}
					i++
				}
				return nil
			})
			if stopped {
				return
			}
			if err != nil {
				yield(vector.Vector{}, err)
				return
			}
		}
		for _, id := range ids[i:] {
			v, ok := added[id]
			if !ok {
				yield(vector.Vector{}, errors.New("semantic/persistence: missing canonical vector; capture all commits from index creation"))
				return
			}
			if !yield(v, nil) {
				return
			}
		}
	}
}

func (s workspaceSegment) scan(ctx context.Context, spec vector.Spec, visit func(vector.Ordinal, vector.Vector) error) error {
	f, err := os.Open(s.path)
	if err != nil {
		return err
	}
	defer f.Close()
	limits, err := workspaceLimits(spec, len(s.ids))
	if err != nil {
		return err
	}
	meta, err := vector.Scan(ctx, f, s.ref.Size, limits, visit)
	if err != nil {
		return err
	}
	if meta.FileRef != s.ref {
		return ErrCorrupt
	}
	return nil
}
