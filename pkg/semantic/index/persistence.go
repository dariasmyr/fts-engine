package index

import (
	"context"
	"errors"
	"reflect"
)

// ErrIndeterminate means Save installed the candidate but could not confirm
// durability. The new view is visible. Reopen before making further changes.
var ErrIndeterminate = errors.New("semantic/persistence: save outcome is indeterminate")

// Persistence is bound to one index at construction. Calls run under the
// writer gate; they must not re-enter mutations, Commit or Compact.
type Persistence interface {
	// CheckWritable checks local state only, without I/O. It must block
	// further writes after an indeterminate save or a known stale base.
	CheckWritable() error
	// Save synchronously persists the candidate against the last committed
	// revision. Do not retain the snapshot or its borrowed additions.
	// Return nil on success, ErrIndeterminate (possibly wrapped) after an
	// uncertain installation, or another error to reject the candidate.
	Save(ctx context.Context, base Revision, snapshot Snapshot) error
}

// Option configures New or Restore.
type Option struct{ persistence Persistence }

// WithPersistence binds a non-nil persistence implementation for the lifetime
// of the index. Supplying this option more than once is invalid.
func WithPersistence(p Persistence) Option { return Option{persistence: p} }

func resolvePersistence(opts []Option) (Persistence, error) {
	if len(opts) == 0 {
		return nil, nil
	}
	if len(opts) != 1 || opts[0].persistence == nil {
		return nil, ErrInvalidConfig
	}
	p := opts[0].persistence
	v := reflect.ValueOf(p)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		if v.IsNil() {
			return nil, ErrInvalidConfig
		}
	}
	return p, nil
}

// HasPersistence reports whether this index has a permanent storage binding.
func (i *Index) HasPersistence() bool { return i.persistence != nil }
