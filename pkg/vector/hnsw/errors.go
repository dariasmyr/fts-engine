package hnsw

import "errors"

var (
	ErrInvalidSource      = errors.New("vector/hnsw: invalid vector storage")
	ErrInvalidQueryConfig = errors.New("vector/hnsw: invalid query configuration")
	ErrInvalidK           = errors.New("vector/hnsw: k must be positive")
	ErrFilterSizeMismatch = errors.New("vector/hnsw: result filter size does not match vector count")
	errInvalidGraph       = errors.New("vector/hnsw: invalid graph")
	errCapacityExceeded   = errors.New("vector/hnsw: build state capacity exceeded")
	errConnectivityRepair = errors.New("vector/hnsw: cannot safely repair graph connectivity")
	errVisitLimit         = errors.New("vector/hnsw: visit limit reached")
)
