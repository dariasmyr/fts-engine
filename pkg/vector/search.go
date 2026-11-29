package vector

// Hit is one vector-search result. Hits are ordered by ascending Distance and
// then ascending Ordinal unless a search API documents a different order.
type Hit struct {
	Ordinal  Ordinal
	Distance float64
}
