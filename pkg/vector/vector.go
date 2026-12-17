package vector

import (
	"fmt"
	"iter"
)

// consumeVectors validates stream cardinality and dimensions without rescanning
// prepared components. The caller must consume each row before yield returns.
func consumeVectors(spec Spec, count int, rows iter.Seq2[Vector, error], consume func(int, Vector)) error {
	i := 0
	for value, err := range rows {
		if err != nil {
			return err
		}
		if i >= count {
			return fmt.Errorf("vector: more than %d rows", count)
		}
		if err := spec.ValidateVector(value); err != nil {
			return fmt.Errorf("vector: row %d: %w", i, err)
		}
		consume(i, value)
		i++
	}
	if i != count {
		return fmt.Errorf("vector: got %d rows, want %d", i, count)
	}
	return nil
}

// Vector is a prepared Float32 row or query. Its components are
// validated, canonicalized, and normalized. A value returned by PrepareInto
// remains valid while its destination buffer is unchanged. The zero value is
// invalid.
type Vector struct {
	components []float32
}

// Query borrows a prepared vector and caches its Int8 encoding on demand.
// Use a separate Query per concurrent search. The borrowed vector must stay
// valid throughout the search.
type Query struct {
	source    Vector
	quantized int8Vector
}

// NewQuery binds a search-local cache to value without copying its components.
func NewQuery(v Vector) Query { return Query{source: v} }

// Vector returns the original unit-length query.
func (q *Query) Vector() Vector {
	if q == nil {
		return Vector{}
	}
	return q.source
}
