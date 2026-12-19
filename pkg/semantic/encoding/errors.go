package encoding

import "errors"

var (
	ErrInvalidConfig               = errors.New("semantic encoding: invalid configuration")
	ErrUnsupportedEncodingBehavior = errors.New("semantic encoding: unsupported encoding behavior version")
	ErrInvalidQuery                = errors.New("semantic encoding: invalid query")
	ErrInvalidDocument             = errors.New("semantic encoding: invalid document")
	ErrInputLimitExceeded          = errors.New("semantic encoding: input limit exceeded")
	ErrEmbeddingCountMismatch      = errors.New("semantic encoding: embedding count mismatch")
)
