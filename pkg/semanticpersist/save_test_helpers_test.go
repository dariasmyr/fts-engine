package semanticpersist

import "github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storagefiles"

type saveFaultInjector struct {
	beforeStep func(storagefiles.Checkpoint) error
	afterStep  func(storagefiles.Checkpoint) error
}

func (i saveFaultInjector) before(checkpoint storagefiles.Checkpoint) error {
	if i.beforeStep == nil {
		return nil
	}
	return i.beforeStep(checkpoint)
}

func (i saveFaultInjector) after(checkpoint storagefiles.Checkpoint) error {
	if i.afterStep == nil {
		return nil
	}
	return i.afterStep(checkpoint)
}

func testCheckpoints(injector saveFaultInjector) storagefiles.Checkpoints {
	return storagefiles.NewCheckpoints(injector.before, injector.after)
}
