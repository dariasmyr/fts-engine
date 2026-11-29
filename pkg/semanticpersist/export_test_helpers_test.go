package semanticpersist

import "github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage"

type exportFaultInjector struct {
	beforeStep func(storage.Checkpoint) error
	afterStep  func(storage.Checkpoint) error
}

func (i exportFaultInjector) before(checkpoint storage.Checkpoint) error {
	if i.beforeStep == nil {
		return nil
	}
	return i.beforeStep(checkpoint)
}

func (i exportFaultInjector) after(checkpoint storage.Checkpoint) error {
	if i.afterStep == nil {
		return nil
	}
	return i.afterStep(checkpoint)
}

func testCheckpoints(injector exportFaultInjector) storage.Checkpoints {
	return storage.NewCheckpoints(injector.before, injector.after)
}
