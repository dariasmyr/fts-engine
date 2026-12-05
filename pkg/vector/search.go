package vector

// ResultFilter controls which local ordinals may appear in vector-search
// results. Its counts describe the searcher's ordinal space and the allowed
// subset of that space.
type ResultFilter interface {
	Allows(Ordinal) bool
	AllowedOrdinalCount() int
	TotalOrdinalCount() uint32
}

// Hit is one vector-search result. Hits are ordered by ascending Distance and
// then ascending Ordinal unless a search API documents a different order.
type Hit struct {
	Ordinal  Ordinal
	Distance float64
}
