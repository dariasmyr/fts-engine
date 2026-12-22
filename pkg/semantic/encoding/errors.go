package encoding

import "errors"

var (
	ErrInvalidConfig          = errors.New("invalid encoder config")
	ErrInvalidQuery           = errors.New("invalid query text")
	ErrInvalidDocument        = errors.New("invalid document")
	ErrInputLimitExceeded     = errors.New("input limit exceeded")
	ErrEmbeddingCountMismatch = errors.New("embedding count mismatch")
)
