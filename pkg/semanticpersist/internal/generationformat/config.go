package generationformat

import "github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/recordcodec"

// Config bounds the generation manifest.
type Config struct {
	recordcodec.Limits
	MaxSegments int
}

func (c Config) validateManifest() error {
	if err := c.ValidateStrings(); err != nil {
		return err
	}
	if c.MaxSegments <= 0 {
		return recordcodec.ErrLimitExceeded
	}
	return nil
}
