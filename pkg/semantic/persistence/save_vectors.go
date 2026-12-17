package persistence

import (
	"context"
	"iter"
	"os"
	"path/filepath"
	"sort"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// A rebuilt segment can contain both persisted and pending vectors.
// VectorIDs increase, so vectors from CURRENT come first.
func (d *lockedDirectory) getVectorsToSave(ctx context.Context, current storedGeneration, vectorMetadata []index.VectorRow, pendingFloat32ByID map[index.VectorID]vector.Vector) iter.Seq2[vector.Vector, error] {
	return func(yield func(vector.Vector, error) bool) {
		firstPendingIndex := sort.Search(len(vectorMetadata), func(i int) bool {
			return vectorMetadata[i].VectorID > current.metadata.MaxAllocatedVectorID
		})
		for v, err := range d.vectorsFromCurrentGeneration(ctx, current, vectorMetadata[:firstPendingIndex]) {
			if !yield(v, err) || err != nil {
				return
			}
		}
		for _, metadata := range vectorMetadata[firstPendingIndex:] {
			v, ok := pendingFloat32ByID[metadata.VectorID]
			if !ok {
				yield(vector.Vector{}, ErrStaleGeneration)
				return
			}
			if !yield(v, nil) {
				return
			}
		}
	}
}

// Both lists are ordered by VectorID. Read each overlapping SVEC through its
// checksum, including stale vectors omitted from the output.
func (d *lockedDirectory) vectorsFromCurrentGeneration(ctx context.Context, current storedGeneration, wanted []index.VectorRow) iter.Seq2[vector.Vector, error] {
	return func(yield func(vector.Vector, error) bool) {
		for i, source := range current.metadata.Segments {
			if len(wanted) == 0 {
				return
			}
			if len(source.Rows) == 0 || source.Rows[len(source.Rows)-1].VectorID < wanted[0].VectorID {
				continue
			}
			ref := current.manifest.Segments[i]
			dir, err := existingObjectPath(d.layout, ref)
			if err != nil {
				yield(vector.Vector{}, err)
				return
			}
			stopped := false
			meta, err := readReferencedFile(filepath.Join(dir, storedVectorsFileName), ref.VectorsFile, d.limits.maxVectorFileBytes(), func(file *os.File) (vector.FileMetadata, error) {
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
			if err == nil && meta.FileRef != ref.VectorsFile {
				err = ErrCorrupt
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
