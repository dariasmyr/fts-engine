package vectorsearch

import (
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

type ordinalFilter struct {
	allowed []bool
	count   int
}

type resultFilter interface {
	Allows(vector.Ordinal) bool
	AllowedOrdinalCount() int
	TotalOrdinalCount() uint32
}

func newOrdinalFilter(total uint32, allowed ...vector.Ordinal) (ordinalFilter, error) {
	filter := ordinalFilter{allowed: make([]bool, int(total))}
	for _, ordinal := range allowed {
		if uint32(ordinal) >= total {
			return ordinalFilter{}, fmt.Errorf("vectorsearch: ordinal %d out of range", ordinal)
		}
		if !filter.allowed[ordinal] {
			filter.allowed[ordinal] = true
			filter.count++
		}
	}
	return filter, nil
}

func newFullOrdinalFilter(total uint32) ordinalFilter {
	filter := ordinalFilter{allowed: make([]bool, int(total)), count: int(total)}
	for ordinal := range filter.allowed {
		filter.allowed[ordinal] = true
	}
	return filter
}

func (f ordinalFilter) Allows(ordinal vector.Ordinal) bool {
	return uint64(ordinal) < uint64(len(f.allowed)) && f.allowed[ordinal]
}

func (f ordinalFilter) AllowedOrdinalCount() int { return f.count }

func (f ordinalFilter) TotalOrdinalCount() uint32 { return uint32(len(f.allowed)) }
