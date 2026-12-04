package index

import "sync"

// PreparedChange holds the mutation gate and a detached snapshot of the view
// awaiting publication. Defer Close immediately after successful preparation.
// Until Publish or Close, searches see the old view and mutations must wait.
// Copies share one decision; the first Publish or Close wins.
type PreparedChange struct {
	Snapshot    Snapshot
	publication *publication
}

type publication struct {
	once      sync.Once
	index     *Index
	candidate stateCandidate
}

// Publish makes the validated candidate searchable and releases the gate.
// It cannot be canceled. Calling it after Close or Publish has no effect.
func (c PreparedChange) Publish() { c.resolve(true) }

// Close releases the gate without publishing. The pending batch remains
// available for retry. Calling Close after Publish is safe.
func (c PreparedChange) Close() { c.resolve(false) }

func (c PreparedChange) resolve(publish bool) {
	p := c.publication
	if p == nil {
		return
	}
	p.once.Do(func() {
		if publish {
			p.index.publishToMemory(p.candidate)
		}
		p.index.unlockMutations()
		p.index = nil
		p.candidate = stateCandidate{}
	})
}
