package recordcodec

// Limits bounds the size of a framed record and its length-prefixed strings.
type Limits struct {
	MaxFileBytes   uint64
	MaxStringBytes int
}

// ValidateFile checks the limit required by records without strings.
func (c Limits) ValidateFile() error {
	if c.MaxFileBytes == 0 {
		return ErrLimitExceeded
	}
	return nil
}

// ValidateStrings also checks the limit required by records containing strings.
func (c Limits) ValidateStrings() error {
	if err := c.ValidateFile(); err != nil {
		return err
	}
	if c.MaxStringBytes <= 0 {
		return ErrLimitExceeded
	}
	return nil
}
