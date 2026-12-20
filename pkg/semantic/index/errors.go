package index

import "errors"

var (
	ErrInvalidDocID       = errors.New("invalid document ID")
	ErrInvalidChunkID     = errors.New("empty chunk ID")
	ErrInvalidField       = errors.New("empty field name")
	ErrInvalidRange       = errors.New("invalid byte range")
	ErrInvalidUTF8        = errors.New("invalid UTF-8")
	ErrInvalidConfig      = errors.New("invalid index config")
	ErrInvalidBatch       = errors.New("invalid document batch")
	ErrDocumentExists     = errors.New("document already exists")
	ErrDocumentNotFound   = errors.New("document not found")
	ErrVectorIDExhausted  = errors.New("vector ID exhausted")
	ErrSegmentIDExhausted = errors.New("segment ID exhausted")
	ErrRevisionExhausted  = errors.New("mutation revision exhausted")
	ErrPendingMutations   = errors.New("commit pending mutations first")
	ErrCapacityExceeded   = errors.New("index capacity exceeded")
	ErrInternalState      = errors.New("inconsistent index state")
	ErrInvalidSegment     = errors.New("invalid segment")
	ErrInvalidQueryConfig = errors.New("invalid search options")
	ErrInvalidQuery       = errors.New("invalid query vectors")
)

// Add a category for errors.Is without repeating the cause in the message.
type classifiedError struct {
	category error
	cause    error
}

func (e classifiedError) Error() string        { return e.cause.Error() }
func (e classifiedError) Unwrap() error        { return e.cause }
func (e classifiedError) Is(target error) bool { return target == e.category }
