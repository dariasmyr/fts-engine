package semanticpersist

import "github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage"

type saveFaultInjector struct {
	beforeStep func(storage.Checkpoint) error
	afterStep  func(storage.Checkpoint) error
}

func (i saveFaultInjector) before(checkpoint storage.Checkpoint) error {
	if i.beforeStep == nil {
		return nil
	}
	return i.beforeStep(checkpoint)
}

func (i saveFaultInjector) after(checkpoint storage.Checkpoint) error {
	if i.afterStep == nil {
		return nil
	}
	return i.afterStep(checkpoint)
}

func testCheckpoints(injector saveFaultInjector) storage.Checkpoints {
	return storage.NewCheckpoints(injector.before, injector.after)
}
