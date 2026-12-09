package hnsw

import (
	"context"
	"slices"
)

const invalidNodeOrdinal = ^nodeOrdinal(0)

type level0Reachability struct {
	isReachable      []bool
	reachedFrom      []nodeOrdinal
	unreachableNodes []nodeOrdinal
	reachableCount   int
}

type connectivityRepairStats struct {
	initiallyUnreachable int
	addedLinks           int
	replacedLinks        int
}

// level0LinkChange is a prepared update to one node's outgoing arrows. For
// example, to add C → B it contains fromNode=C and C's complete updated list.
type level0LinkChange struct {
	fromNode        nodeOrdinal
	updatedLinks    []buildNeighbor
	replacesOldLink bool
}

// validateLevel0Reachability follows level-0 arrows from the entry node:
//
//	entry A → B → C     D → A
//
// A, B, and C are reachable. D is not: its arrow points in the wrong
// direction. reachedFrom records the first arrow used to reach each node. For
// example, reachedFrom[C] == B means that preserving B → C preserves the
// known path to C while repair changes other links.
func validateLevel0Reachability(ctx context.Context, graph mutableGraph) (level0Reachability, error) {
	if err := ctx.Err(); err != nil {
		return level0Reachability{}, err
	}
	nodes := len(graph.nodes)
	state := level0Reachability{
		isReachable: make([]bool, nodes),
		reachedFrom: make([]nodeOrdinal, nodes),
	}
	for i := range state.reachedFrom {
		state.reachedFrom[i] = invalidNodeOrdinal
	}
	if nodes == 0 {
		if graph.hasEntry {
			return level0Reachability{}, errInvalidGraph
		}
		return state, nil
	}
	if !graph.hasEntry || uint64(graph.entry) >= uint64(nodes) {
		return level0Reachability{}, errInvalidGraph
	}

	queue := make([]nodeOrdinal, 1, nodes)
	queue[0] = graph.entry
	state.isReachable[graph.entry] = true
	state.reachedFrom[graph.entry] = graph.entry
	state.reachableCount = 1
	work := 0
	for head := 0; head < len(queue); head++ {
		if err := periodicContextError(ctx, work); err != nil {
			return level0Reachability{}, err
		}
		work++
		node := queue[head]
		if len(graph.nodes[node].links) == 0 {
			return level0Reachability{}, errInvalidGraph
		}
		for _, neighbor := range graph.nodes[node].links[0] {
			if err := periodicContextError(ctx, work); err != nil {
				return level0Reachability{}, err
			}
			work++
			if uint64(neighbor.node) >= uint64(nodes) || neighbor.node == node {
				return level0Reachability{}, errInvalidGraph
			}
			if state.isReachable[neighbor.node] {
				continue
			}
			state.isReachable[neighbor.node] = true
			state.reachedFrom[neighbor.node] = node
			state.reachableCount++
			queue = append(queue, neighbor.node)
		}
	}
	state.unreachableNodes = make([]nodeOrdinal, 0, nodes-state.reachableCount)
	for node, isReachable := range state.isReachable {
		if err := periodicContextError(ctx, work); err != nil {
			return level0Reachability{}, err
		}
		work++
		if !isReachable {
			state.unreachableNodes = append(state.unreachableNodes, nodeOrdinal(node))
		}
	}
	return state, ctx.Err()
}

func sortBuildNeighbors(ctx context.Context, links []buildNeighbor) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	slices.SortFunc(links, func(a, c buildNeighbor) int {
		if a.distance < c.distance {
			return -1
		}
		if a.distance > c.distance {
			return 1
		}
		if a.node < c.node {
			return -1
		}
		if a.node > c.node {
			return 1
		}
		return 0
	})
	return ctx.Err()
}

func containsBuildNeighbor(links []buildNeighbor, node nodeOrdinal) bool {
	return slices.ContainsFunc(links, func(neighbor buildNeighbor) bool {
		return neighbor.node == node
	})
}

func undoReachabilityMarks(state *level0Reachability, nodes []nodeOrdinal) {
	for _, node := range nodes {
		state.isReachable[node] = false
		state.reachedFrom[node] = invalidNodeOrdinal
		state.reachableCount--
	}
}
