package generationcodec

import "github.com/dariasmyr/fts-engine/v2/internal/binio/record"

// Config bounds the generation manifest.
type Config struct {
	record.Limits
	MaxSegments int
}

func (c Config) validateManifest() error {
	if err := c.ValidateStrings(); err != nil {
		return err
	}
	if c.MaxSegments <= 0 {
		return record.ErrLimitExceeded
	}
	return nil
}
