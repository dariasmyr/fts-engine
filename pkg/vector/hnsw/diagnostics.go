package hnsw

// Diagnostics returns aggregate topology and storage information without
// exposing the packed graph representation.
func (i *Index) Diagnostics() Diagnostics {
	if i == nil || i.graph == nil || i.vectors == nil {
		return Diagnostics{MaxLevel: -1}
	}
	graph := i.graph
	levels := graph.Levels()
	level0Offsets := graph.Level0Offsets()
	level0Links := graph.Level0Neighbors()
	upperNodeOffsets := graph.UpperNodeOffsets()
	upperLinkOffsets := graph.UpperLinkOffsets()
	upperLinks := graph.UpperNeighbors()

	diagnostics := Diagnostics{
		Build:    buildInfoFromInternal(graph.BuildInfo()),
		Graph:    statsFromGraph(graph),
		MaxLevel: -1,
	}
	entry, hasEntry := graph.Entry()
	if levels.Len() > 0 {
		diagnostics.MaxLevel = int(levels.At(int(entry)))
		diagnostics.LevelNodeCounts = make([]int, diagnostics.MaxLevel+1)
		diagnostics.LevelLinkCounts = make([]int, diagnostics.MaxLevel+1)
	}
	for node := range levels.Len() {
		maxLevel := levels.At(node)
		diagnostics.LevelPlacements += int(maxLevel)
		for level := 0; level <= int(maxLevel); level++ {
			diagnostics.LevelNodeCounts[level]++
			if level == 0 {
				degree := int(level0Offsets.At(node+1) - level0Offsets.At(node))
				diagnostics.LevelLinkCounts[level] += degree
				if degree == 0 {
					diagnostics.ZeroDegreeNodes++
				}
				continue
			}
			placement := upperNodeOffsets.At(node) + uint32(level-1)
			diagnostics.LevelLinkCounts[level] += int(
				upperLinkOffsets.At(int(placement)+1) - upperLinkOffsets.At(int(placement)),
			)
		}
	}
	if hasEntry {
		visited := make([]bool, levels.Len())
		queue := []uint32{entry}
		visited[entry] = true
		for len(queue) > 0 {
			node := queue[0]
			queue = queue[1:]
			diagnostics.ReachableNodes++
			start := level0Offsets.At(int(node))
			end := level0Offsets.At(int(node) + 1)
			for position := start; position < end; position++ {
				neighbor := level0Links.At(int(position))
				if !visited[neighbor] {
					visited[neighbor] = true
					queue = append(queue, neighbor)
				}
			}
		}
	}
	diagnostics.UnreachableNodes = levels.Len() - diagnostics.ReachableNodes
	diagnostics.VectorBytes = uint64(i.Len()) * uint64(i.Dimensions()) * 4
	diagnostics.NodeMetadataBytes = uint64(levels.Len())
	diagnostics.OffsetBytes = uint64(level0Offsets.Len()+upperNodeOffsets.Len()+upperLinkOffsets.Len()) * 4
	diagnostics.LinkBytes = uint64(level0Links.Len()+upperLinks.Len()) * 4
	return diagnostics
}
