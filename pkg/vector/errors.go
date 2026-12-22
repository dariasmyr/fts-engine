package vector

import "errors"

var (
	ErrNilContext        = errors.New("vector: nil context")
	ErrOrdinalOutOfRange = errors.New("vector: ordinal out of range")
)
