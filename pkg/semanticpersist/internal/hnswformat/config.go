package hnswformat

// Config bounds the SVEC vector side of a persisted HNSW segment.
type Config struct {
	MaxVectorBytes uint64
	MaxDimensions  int
	MaxVectors     int
	MaxK           int
}

func (c Config) validate() error {
	if c.MaxVectorBytes == 0 ||
		c.MaxDimensions <= 0 || c.MaxVectors <= 0 || c.MaxK <= 0 {
		return ErrLimitExceeded
	}
	return nil
}
