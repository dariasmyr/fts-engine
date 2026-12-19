package index

import (
	"context"
	"io"
	"iter"
	"path/filepath"
	"sort"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/storage"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// A rebuilt segment can contain both persisted and pending vectors.
// VectorIDs increase, so vectors from CURRENT come first.
func (d *lockedDirectory) getVectorsToSave(ctx context.Context, current storedGeneration, vectorMetadata []vectorRow, additions iter.Seq2[VectorID, vector.Vector]) iter.Seq2[vector.Vector, error] {
	return func(yield func(vector.Vector, error) bool) {
		firstPendingIndex := sort.Search(len(vectorMetadata), func(i int) bool {
			return vectorMetadata[i].VectorID > current.metadata.MaxAllocatedVectorID
		})
		for v, err := range d.vectorsFromCurrentGeneration(ctx, current, vectorMetadata[:firstPendingIndex]) {
			if !yield(v, err) || err != nil {
				return
			}
		}
		// Pending rows form the ordered suffix, even when capacity compaction
		// merges them with committed rows. Borrow them without building a map.
		pending := vectorMetadata[firstPendingIndex:]
		if len(pending) == 0 {
			return
		}
		for id, v := range additions {
			if id < pending[0].VectorID {
				continue
			}
			if id != pending[0].VectorID {
				yield(vector.Vector{}, ErrStaleGeneration)
				return
			}
			if !yield(v, nil) {
				return
			}
			pending = pending[1:]
			if len(pending) == 0 {
				return
			}
		}
		yield(vector.Vector{}, ErrStaleGeneration)
	}
}

// Both lists are ordered by VectorID. Read each overlapping SVEC through its
// checksum, including stale vectors omitted from the output.
func (d *lockedDirectory) vectorsFromCurrentGeneration(ctx context.Context, current storedGeneration, wanted []vectorRow) iter.Seq2[vector.Vector, error] {
	return func(yield func(vector.Vector, error) bool) {
		for i, source := range current.metadata.Segments {
			if len(wanted) == 0 {
				return
			}
			if len(source.Rows) == 0 || source.Rows[len(source.Rows)-1].VectorID < wanted[0].VectorID {
				continue
			}
			ref := current.manifest.Segments[i]
			if err := d.checkpoints.before(ctx, checkpointReadCanonical); err != nil {
				yield(vector.Vector{}, err)
				return
			}
			dir, err := existingObjectPath(d.layout, ref)
			if err != nil {
				yield(vector.Vector{}, corruptMissingReference(err))
				return
			}
			stopped := false
			meta, err := storage.ReadFile(filepath.Join(dir, storage.VectorsFileName), ref.VectorsFile, d.limits.maxVectorFileBytes(), func(file io.Reader) (vector.FileMetadata, error) {
				return vector.Scan(ctx, file, ref.VectorsFile.Size, d.limits.vectorFileLimits(), func(ord vector.Ordinal, v vector.Vector) error {
					if int(ord) >= len(source.Rows) {
						return ErrCorrupt
					}
					if len(wanted) == 0 || source.Rows[ord].VectorID < wanted[0].VectorID {
						return nil
					}
					if source.Rows[ord] != wanted[0] {
						return ErrStaleGeneration
					}
					if !yield(v, nil) {
						stopped = true
						return context.Canceled
					}
					wanted = wanted[1:]
					return nil
				})
			})
			if stopped {
				return
			}
			if err != nil {
				yield(vector.Vector{}, mapReferencedReadError(err))
				return
			}
			if meta.FileRef != ref.VectorsFile {
				err = ErrCorrupt
			} else {
				err = d.checkpoints.after(checkpointReadCanonical)
			}
			if err != nil {
				yield(vector.Vector{}, mapFormatError(err))
				return
			}
		}
		if len(wanted) != 0 {
			yield(vector.Vector{}, ErrStaleGeneration)
		}
	}
}
