package recordcodec

import "errors"

// Preserve the error text used before the codec was split from generationformat.
var (
	ErrCorrupt            = errors.New("generationformat: corrupt data")
	ErrUnsupportedVersion = errors.New("generationformat: unsupported version")
	ErrLimitExceeded      = errors.New("generationformat: configured limit exceeded")
)
