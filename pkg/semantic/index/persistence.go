package index

import (
	"context"
	"errors"
)

// ErrIndeterminate means Save installed the candidate but could not confirm
// durability. The new view is visible. Reopen before making further changes.
var ErrIndeterminate = errors.New("semantic/persistence: save outcome is indeterminate")

// storageWriter is bound to one index at construction. Calls run under the
// writer gate; they must not re-enter mutations, Commit or Compact.
type storageWriter interface {
	// checkWritable checks local state only, without I/O. It must block
	// further writes after an indeterminate save or a known stale base.
	checkWritable() error
	// saveCandidate synchronously persists the candidate against the last committed
	// revision. Do not retain the snapshot or its borrowed additions.
	// Return nil on success, ErrIndeterminate (possibly wrapped) after an
	// uncertain installation, or another error to reject the candidate.
	saveCandidate(ctx context.Context, base indexRevision, snapshot indexSnapshot) error
}

// HasPersistence reports whether this index has a permanent storage binding.
func (i Index) HasPersistence() bool { return i.state != nil && i.state.persistence != nil }
