package hnsw

import (
	"context"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/store"
)

// buildState owns the mutable state used to construct one HNSW graph. It is
// single-writer and is not searchable.
type buildState struct {
	config    BuildConfig
	spec      vector.Spec
	vectors   *store.Dense
	graph     mutableGraph
	rng       levelRNG
	workspace buildWorkspace
}

func newBuildState(
	config BuildConfig,
	spec vector.Spec,
	vectors *store.Dense,
	vectorCount int,
) *buildState {
	return &buildState{
		config:  config,
		spec:    spec,
		vectors: vectors,
		graph: mutableGraph{
			nodes: make([]mutableNode, 0, vectorCount),
		},
		rng: newLevelRNG(config.Seed),
		workspace: buildWorkspace{
			seenEpoch: make([]uint32, vectorCount),
		},
	}
}

// addNextNode registers the next already validated vector row.
func (b *buildState) addNextNode(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(b.graph.nodes) >= cap(b.graph.nodes) {
		return errCapacityExceeded
	}

	ordinal := nodeOrdinal(len(b.graph.nodes))
	level := b.rng.level(b.config.MaxNeighbors)
	b.graph.nodes = append(b.graph.nodes, mutableNode{
		level: level,
		// preallocate the slice of links for each level
		// we will fill the links later during the insert process
		links: make([][]buildNeighbor, int(level)+1),
	})

	if !b.graph.hasEntry {
		b.graph.entry = ordinal
		b.graph.hasEntry = true
		return nil
	}
	return b.insert(ctx, ordinal)
}

func (b *buildState) finish(ctx context.Context, config Config) (*Index, error) {
	reachability, err := validateLevel0Reachability(ctx, b.graph)
	if err != nil {
		return nil, err
	}
	if len(reachability.unreachableNodes) > 0 {
		if _, err := b.repairLevel0Connectivity(ctx, reachability); err != nil {
			return nil, err
		}
		final, err := validateLevel0Reachability(ctx, b.graph)
		if err != nil {
			return nil, err
		}
		if len(final.unreachableNodes) > 0 {
			return nil, errConnectivityRepair
		}
	}

	graph, err := packGraph(ctx, b.spec, b.config.info(), b.graph)
	if err != nil {
		return nil, err
	}
	return newIndex(graph, b.vectors, config)
}

func (b *buildState) insert(ctx context.Context, newNode nodeOrdinal) error {
	newNodeLevel := int(b.graph.nodes[newNode].level)
	entryNode := b.graph.entry
	entryLevel := int(b.graph.nodes[entryNode].level)
	closestCandidate := candidate{
		node:     entryNode,
		distance: distanceNodes(b.vectors, newNode, entryNode),
		accepted: true,
	}

	// Descend through levels where the new node will not have links. The
	// closest node found on one level is the starting point for the next.
	for level := entryLevel; level > newNodeLevel; level-- {
		var err error
		closestCandidate, err = b.findClosestCandidateOnLevel(ctx, newNode, closestCandidate, level)
		if err != nil {
			return err
		}
	}

	// On levels shared with the existing graph, find candidate neighbors,
	// select actual links, and use those candidates to seed the next level.
	levelStartCandidates := append(b.workspace.levelStartCandidates[:0], closestCandidate)
	for level := min(newNodeLevel, entryLevel); level >= 0; level-- {
		if err := ctx.Err(); err != nil {
			return err
		}
		nearestCandidatesOnLevel, err := b.findNearestCandidatesOnLevel(
			ctx,
			newNode,
			levelStartCandidates,
			b.config.EfConstruction,
			level,
		)
		if err != nil {
			return err
		}
		selection, err := b.selectNeighbors(
			ctx,
			nearestCandidatesOnLevel,
			b.config.MaxNeighbors,
			true,
			b.graph.nodes[newNode].links[level],
		)
		if err != nil {
			return err
		}
		selectedNeighbors := selection.neighbors
		b.graph.nodes[newNode].links[level] = selectedNeighbors
		b.setVerifiedPrefix(newNode, level, selection.verifiedCount)
		for i, neighbor := range selectedNeighbors {
			if err := periodicContextError(ctx, i); err != nil {
				return err
			}
			if err := b.addReverseLink(ctx, neighbor.node, newNode, level); err != nil {
				return err
			}
		}
		// At the next lower level, reuse both the nodes and their target-relative
		// distances as search starting points.
		if len(nearestCandidatesOnLevel) > 0 {
			levelStartCandidates = append(levelStartCandidates[:0], nearestCandidatesOnLevel...)
		}
		// reset the workspace for the next level
		b.workspace.nearestCandidates = nearestCandidatesOnLevel[:0]
	}
	// reset the workspace for the next insertion
	b.workspace.levelStartCandidates = levelStartCandidates[:0]
	if newNodeLevel > entryLevel {
		b.graph.entry = newNode
	}
	return ctx.Err()
}

// findClosestCandidateOnLevel performs greedy descent through a level above
// the new node's own level. The new node cannot have links there, so this only
// finds a closer entry point for the next lower level.
func (b *buildState) findClosestCandidateOnLevel(
	ctx context.Context,
	targetNode nodeOrdinal,
	startCandidate candidate,
	level int,
) (candidate, error) {
	closestCandidate := startCandidate
	processedItems := 0
	for {
		if err := periodicContextError(ctx, processedItems); err != nil {
			return candidate{}, err
		}
		processedItems++
		closerCandidate := closestCandidate
		for _, neighbor := range b.graph.nodes[closestCandidate.node].links[level] {
			if err := periodicContextError(ctx, processedItems); err != nil {
				return candidate{}, err
			}
			processedItems++
			distance := distanceNodes(b.vectors, targetNode, neighbor.node)
			if distance < closestCandidate.distance &&
				(distance < closerCandidate.distance ||
					distance == closerCandidate.distance && neighbor.node < closerCandidate.node) {
				closerCandidate = candidate{
					node:     neighbor.node,
					distance: distance,
					accepted: true,
				}
			}
		}
		if closerCandidate.node == closestCandidate.node {
			return closestCandidate, nil
		}
		closestCandidate = closerCandidate
	}
}

// findNearestCandidatesOnLevel searches a level shared by the new node and the
// existing graph, from the new node's highest shared level down through level
// 0. It keeps up to candidateLimit nearest nodes for neighbor selection while
// expanding the nearest pending node first.
func (b *buildState) findNearestCandidatesOnLevel(
	ctx context.Context,
	targetNode nodeOrdinal,
	startCandidates []candidate,
	candidateLimit int,
	level int,
) ([]candidate, error) {
	maxCandidates := min(candidateLimit, len(b.graph.nodes)-1)
	nearestCandidates := newResultHeapWithBuffer(maxCandidates, b.workspace.nearestCandidates)
	pendingCandidates := candidateHeap{
		items: prepareEmptyBuffer(b.workspace.pendingCandidates, min(maxCandidates, len(startCandidates))),
	}
	b.workspace.nextEpoch()

	considerCandidate := func(start candidate) {
		if start.node == targetNode || !b.workspace.markSeen(start.node) {
			return
		}
		candidate := candidate{
			node:     start.node,
			distance: start.distance,
			accepted: true,
		}
		pendingCandidates.Push(candidate)
		nearestCandidates.Add(candidate)
	}
	processedItems := 0
	// A candidate remains worth exploring while the result beam has space or
	// it is closer than the current worst result.
	addCandidateIfCompetitive := func(node nodeOrdinal, distance float64) {
		neighborCandidate := candidate{
			node:     node,
			distance: distance,
			accepted: true,
		}
		farthestNearestCandidate, hasNearestCandidate := nearestCandidates.Worst()
		isCandidateSetFull := nearestCandidates.Len() >= maxCandidates
		if !hasNearestCandidate || !isCandidateSetFull ||
			candidateCloser(neighborCandidate, farthestNearestCandidate) {
			pendingCandidates.Push(neighborCandidate)
			nearestCandidates.Add(neighborCandidate)
		}
	}
	for _, startCandidate := range startCandidates {
		if err := periodicContextError(ctx, processedItems); err != nil {
			return nil, err
		}
		processedItems++
		considerCandidate(startCandidate)
	}
	for pendingCandidates.Len() > 0 {
		if err := periodicContextError(ctx, processedItems); err != nil {
			return nil, err
		}
		processedItems++
		closestPendingCandidate, _ := pendingCandidates.Pop()
		farthestNearestCandidate, hasNearestCandidate := nearestCandidates.Worst()
		isCandidateSetFull := nearestCandidates.Len() >= maxCandidates
		if hasNearestCandidate && isCandidateSetFull &&
			candidateCloser(farthestNearestCandidate, closestPendingCandidate) {
			break
		}
		var neighborBatch [4]nodeOrdinal
		batchCount := 0
		for _, neighbor := range b.graph.nodes[closestPendingCandidate.node].links[level] {
			if err := periodicContextError(ctx, processedItems); err != nil {
				return nil, err
			}
			processedItems++
			if neighbor.node == targetNode || !b.workspace.markSeen(neighbor.node) {
				continue
			}
			// Batch only unique, unseen neighbors. This preserves the guarantee
			// that every node is evaluated at most once during this level search.
			neighborBatch[batchCount] = neighbor.node
			batchCount++
			if batchCount == len(neighborBatch) {
				// Calculate distances for the whole batch instead of one call per neighbor.
				distances := distanceNodesBatch(b.vectors, targetNode, neighborBatch, batchCount)
				// Apply results in link order so heap decisions remain identical to
				// the original scalar search.
				for i := range batchCount {
					addCandidateIfCompetitive(neighborBatch[i], distances[i])
				}
				batchCount = 0
			}
		}
		// Process the final one to three nodes without allocation. The batch
		// dispatcher uses scalar, batch x2, or batch x2 plus scalar respectively.
		if batchCount > 0 {
			distances := distanceNodesBatch(b.vectors, targetNode, neighborBatch, batchCount)
			for i := range batchCount {
				addCandidateIfCompetitive(neighborBatch[i], distances[i])
			}
		}
	}
	b.workspace.pendingCandidates = pendingCandidates.items[:0]
	return nearestCandidates.items, ctx.Err()
}

// repairLevel0Connectivity keeps adding reachable → unreachable arrows until
// every node can be reached from entry. It never publishes partial work:
// freeze validates the finished graph again before packing it.
func (b *buildState) repairLevel0Connectivity(
	ctx context.Context,
	state level0Reachability,
) (connectivityRepairStats, error) {
	stats := connectivityRepairStats{initiallyUnreachable: len(state.unreachableNodes)}
	if stats.initiallyUnreachable == 0 {
		return stats, ctx.Err()
	}
	if len(b.graph.nodes) == 0 || !b.graph.hasEntry || state.reachableCount == 0 {
		return stats, errConnectivityRepair
	}

	// Each iteration adds an arrow from the reachable side to one unreachable
	// node. Following that node's existing arrows may make its whole component
	// reachable at once:
	//
	//	entry A → C     D → E → F
	//	       add C → D
	//	entry A → C → D → E → F
	nextUnreachableIndex := 0
	for state.reachableCount < len(b.graph.nodes) {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		for nextUnreachableIndex < len(state.isReachable) && state.isReachable[nextUnreachableIndex] {
			nextUnreachableIndex++
		}
		if nextUnreachableIndex == len(state.isReachable) {
			return stats, errConnectivityRepair
		}
		unreachableNode := nodeOrdinal(nextUnreachableIndex)
		linkChange, err := b.findLinkToUnreachableNode(
			ctx,
			unreachableNode,
			state,
		)
		if err != nil {
			return stats, err
		}

		reachableNode := linkChange.fromNode
		previousReachableNodeLinks := b.graph.nodes[reachableNode].links[0]
		b.graph.nodes[reachableNode].links[0] = linkChange.updatedLinks
		b.clearVerifiedLinks(reachableNode, 0)
		previousUnreachableNodeLinks := b.graph.nodes[unreachableNode].links[0]
		addedReverseLink, err := b.addReverseRepairLinkIfSpace(
			ctx,
			unreachableNode,
			reachableNode,
		)
		if err != nil {
			b.graph.nodes[reachableNode].links[0] = previousReachableNodeLinks
			b.clearVerifiedLinks(reachableNode, 0)
			return stats, err
		}

		reachableBefore := state.reachableCount
		newlyReachableNodes, err := b.markNodesReachableFrom(
			ctx,
			&state,
			unreachableNode,
			reachableNode,
		)
		if err != nil || state.reachableCount <= reachableBefore {
			b.graph.nodes[reachableNode].links[0] = previousReachableNodeLinks
			b.clearVerifiedLinks(reachableNode, 0)
			if addedReverseLink {
				b.graph.nodes[unreachableNode].links[0] = previousUnreachableNodeLinks
				b.clearVerifiedLinks(unreachableNode, 0)
			}
			undoReachabilityMarks(&state, newlyReachableNodes)
			if err != nil {
				return stats, err
			}
			return stats, errConnectivityRepair
		}
		stats.addedLinks++
		if linkChange.replacesOldLink {
			stats.replacedLinks++
		}
	}
	return stats, ctx.Err()
}

// findLinkToUnreachableNode chooses the reachable end of a new arrow:
//
//	reachableNode → unreachableNode
//
// It first uses the normal HNSW level search to prefer nearby vectors. The
// linear scan is only a fallback when those nearby nodes are full and cannot
// safely replace a link.
func (b *buildState) findLinkToUnreachableNode(
	ctx context.Context,
	unreachableNode nodeOrdinal,
	state level0Reachability,
) (level0LinkChange, error) {
	startCandidates := []candidate{{
		node:     b.graph.entry,
		distance: distanceNodes(b.vectors, unreachableNode, b.graph.entry),
		accepted: true,
	}}
	reachableCandidates, err := b.findNearestCandidatesOnLevel(
		ctx,
		unreachableNode,
		startCandidates,
		b.config.EfConstruction,
		0,
	)
	if err != nil {
		return level0LinkChange{}, err
	}
	defer func() {
		b.workspace.nearestCandidates = reachableCandidates[:0]
	}()
	if err := sortNeighbors(ctx, reachableCandidates); err != nil {
		return level0LinkChange{}, err
	}
	for _, candidate := range reachableCandidates {
		if !state.isReachable[candidate.node] {
			continue
		}
		linkChange, canConnect, err := b.planLinkToUnreachableNode(
			ctx,
			candidate.node,
			unreachableNode,
			state,
			false,
		)
		if err != nil {
			return level0LinkChange{}, err
		}
		if canConnect {
			return linkChange, nil
		}
	}

	closestReachableNode, err := b.findClosestReachableNodeWithLinkSpace(
		ctx,
		unreachableNode,
		state,
	)
	if err != nil {
		return level0LinkChange{}, err
	}
	linkChange, canConnect, err := b.planLinkToUnreachableNode(
		ctx,
		closestReachableNode,
		unreachableNode,
		state,
		true,
	)
	if err != nil {
		return level0LinkChange{}, err
	}
	if !canConnect {
		return level0LinkChange{}, errConnectivityRepair
	}
	return linkChange, nil
}

// findClosestReachableNodeWithLinkSpace is the exhaustive fallback. A node is
// usable when it either has a free level-0 slot or has an old arrow that can be
// replaced without losing any currently reachable node.
func (b *buildState) findClosestReachableNodeWithLinkSpace(
	ctx context.Context,
	unreachableNode nodeOrdinal,
	state level0Reachability,
) (nodeOrdinal, error) {
	closestReachableNode := invalidNodeOrdinal
	closestDistance := 0.0
	for node, isReachable := range state.isReachable {
		if err := periodicContextError(ctx, node); err != nil {
			return 0, err
		}
		if !isReachable {
			continue
		}
		reachableNode := nodeOrdinal(node)
		if !b.canAddOrReplaceLink(reachableNode, state) {
			continue
		}
		distance := distanceNodes(b.vectors, unreachableNode, reachableNode)
		if closestReachableNode == invalidNodeOrdinal || distance < closestDistance ||
			distance == closestDistance && reachableNode < closestReachableNode {
			closestReachableNode = reachableNode
			closestDistance = distance
		}
	}
	if closestReachableNode == invalidNodeOrdinal {
		return 0, errConnectivityRepair
	}
	return closestReachableNode, nil
}

// planLinkToUnreachableNode prepares the new level-0 links for:
//
//	reachableNode → unreachableNode
//
// If reachableNode has space, the arrow is appended. If it is full, normal
// HNSW neighbor selection gets the first chance to choose which arrow to drop.
// During the exhaustive fallback, allowDirectSafeReplacement permits replacing
// the farthest arrow that is not needed by the known paths from entry.
func (b *buildState) planLinkToUnreachableNode(
	ctx context.Context,
	reachableNode, unreachableNode nodeOrdinal,
	state level0Reachability,
	allowDirectSafeReplacement bool,
) (level0LinkChange, bool, error) {
	links := b.graph.nodes[reachableNode].links[0]
	limit := b.config.MaxNeighbors * 2
	if limit <= 0 {
		return level0LinkChange{}, false, nil
	}
	if len(links) > limit || containsBuildNeighbor(links, unreachableNode) {
		return level0LinkChange{}, false, errInvalidGraph
	}
	if len(links) < limit {
		updatedLinks := append([]buildNeighbor(nil), links...)
		updatedLinks = append(updatedLinks, buildNeighbor{
			node:     unreachableNode,
			distance: distanceNodes(b.vectors, reachableNode, unreachableNode),
		})
		if err := sortBuildNeighbors(ctx, updatedLinks); err != nil {
			return level0LinkChange{}, false, err
		}
		return level0LinkChange{fromNode: reachableNode, updatedLinks: updatedLinks}, true, nil
	}

	if !allowDirectSafeReplacement {
		selectionCandidates := make([]candidate, 0, len(links)+1)
		for _, neighbor := range links {
			selectionCandidates = append(selectionCandidates, candidate{
				node: neighbor.node, distance: neighbor.distance,
			})
		}
		selectionCandidates = append(selectionCandidates, candidate{
			node: unreachableNode, distance: distanceNodes(b.vectors, reachableNode, unreachableNode),
		})
		selectedLinks, err := b.selectClosestNeighbors(ctx, selectionCandidates, limit)
		if err != nil {
			return level0LinkChange{}, false, err
		}
		if !containsBuildNeighbor(selectedLinks, unreachableNode) {
			return level0LinkChange{}, false, nil
		}
		for _, previousNeighbor := range links {
			wasRemoved := !containsBuildNeighbor(selectedLinks, previousNeighbor.node)
			isNeededForKnownPath := state.reachedFrom[previousNeighbor.node] == reachableNode
			if wasRemoved && isNeededForKnownPath {
				return level0LinkChange{}, false, nil
			}
		}
		return level0LinkChange{
			fromNode:        reachableNode,
			updatedLinks:    selectedLinks,
			replacesOldLink: true,
		}, true, nil
	}

	replaceIndex, found := b.findReplaceableLink(reachableNode, state)
	if !found {
		return level0LinkChange{}, false, nil
	}
	updatedLinks := append([]buildNeighbor(nil), links...)
	updatedLinks[replaceIndex] = buildNeighbor{
		node:     unreachableNode,
		distance: distanceNodes(b.vectors, reachableNode, unreachableNode),
	}
	if err := sortBuildNeighbors(ctx, updatedLinks); err != nil {
		return level0LinkChange{}, false, err
	}
	return level0LinkChange{
		fromNode:        reachableNode,
		updatedLinks:    updatedLinks,
		replacesOldLink: true,
	}, true, nil
}

// canAddOrReplaceLink reports whether reachableNode can provide the left side
// of reachableNode → unreachableNode without exceeding the level-0 limit.
func (b *buildState) canAddOrReplaceLink(reachableNode nodeOrdinal, state level0Reachability) bool {
	links := b.graph.nodes[reachableNode].links[0]
	limit := b.config.MaxNeighbors * 2
	if len(links) < limit {
		return true
	}
	if len(links) > limit {
		return false
	}
	_, found := b.findReplaceableLink(reachableNode, state)
	return found
}

// findReplaceableLink returns the farthest arrow that is not part of the
// recorded paths from entry. For example:
//
//	entry A → C → E
//	      A → D
//	      C → D     // removable: A → D remains
//
// C → E is not removable when reachedFrom[E] == C, because it is the recorded
// path to E. C → D is removable when reachedFrom[D] == A.
func (b *buildState) findReplaceableLink(
	reachableNode nodeOrdinal,
	state level0Reachability,
) (int, bool) {
	links := b.graph.nodes[reachableNode].links[0]
	replaceIndex := -1
	farthestDistance := 0.0
	for i, neighbor := range links {
		if state.reachedFrom[neighbor.node] == reachableNode {
			continue
		}
		distance := neighbor.distance
		if replaceIndex < 0 || distance > farthestDistance ||
			distance == farthestDistance && neighbor.node > links[replaceIndex].node {
			replaceIndex = i
			farthestDistance = distance
		}
	}
	return replaceIndex, replaceIndex >= 0
}

// addReverseRepairLinkIfSpace optionally turns:
//
//	reachableNode → newlyReachableNode
//
// into a two-way connection. The forward arrow above restores reachability;
// the reverse arrow is only a navigation improvement, so it is skipped rather
// than pruning another link when newlyReachableNode is full.
func (b *buildState) addReverseRepairLinkIfSpace(
	ctx context.Context,
	newlyReachableNode, reachableNode nodeOrdinal,
) (bool, error) {
	links := b.graph.nodes[newlyReachableNode].links[0]
	if containsBuildNeighbor(links, reachableNode) || len(links) >= b.config.MaxNeighbors*2 {
		return false, nil
	}
	updated := append([]buildNeighbor(nil), links...)
	updated = append(updated, buildNeighbor{
		node:     reachableNode,
		distance: distanceNodes(b.vectors, newlyReachableNode, reachableNode),
	})
	if err := sortBuildNeighbors(ctx, updated); err != nil {
		return false, err
	}
	b.graph.nodes[newlyReachableNode].links[0] = updated
	b.clearVerifiedLinks(newlyReachableNode, 0)
	return true, nil
}

// markNodesReachableFrom follows existing arrows from startNode. One repair
// link may therefore restore a whole component:
//
//	before: entry A → C     D → E → F
//	after:  entry A → C → D → E → F
func (b *buildState) markNodesReachableFrom(
	ctx context.Context,
	state *level0Reachability,
	startNode, reachedFrom nodeOrdinal,
) ([]nodeOrdinal, error) {
	if state.isReachable[startNode] {
		return nil, nil
	}
	newlyReachableNodes := make([]nodeOrdinal, 1)
	newlyReachableNodes[0] = startNode
	state.isReachable[startNode] = true
	state.reachedFrom[startNode] = reachedFrom
	state.reachableCount++
	work := 0
	for head := 0; head < len(newlyReachableNodes); head++ {
		if err := periodicContextError(ctx, work); err != nil {
			return newlyReachableNodes, err
		}
		work++
		node := newlyReachableNodes[head]
		for _, neighbor := range b.graph.nodes[node].links[0] {
			if err := periodicContextError(ctx, work); err != nil {
				return newlyReachableNodes, err
			}
			work++
			if uint64(neighbor.node) >= uint64(len(b.graph.nodes)) || neighbor.node == node {
				return newlyReachableNodes, errInvalidGraph
			}
			if state.isReachable[neighbor.node] {
				continue
			}
			state.isReachable[neighbor.node] = true
			state.reachedFrom[neighbor.node] = node
			state.reachableCount++
			newlyReachableNodes = append(newlyReachableNodes, neighbor.node)
		}
	}
	return newlyReachableNodes, ctx.Err()
}

func (b *buildState) selectClosestNeighbors(ctx context.Context, candidates []candidate, limit int) ([]buildNeighbor, error) {
	selection, err := b.selectNeighbors(ctx, candidates, limit, true, nil)
	return selection.neighbors, err
}

func (b *buildState) selectNeighbors(
	ctx context.Context,
	candidates []candidate,
	limit int,
	fillFromRejected bool,
	selectedBuffer []buildNeighbor,
) (neighborSelection, error) {
	// The returned neighbors reuse selectedBuffer when it has enough capacity.
	// Callers that install the result in the graph therefore transfer that
	// buffer to the graph; rejected candidates remain build scratch.
	// sort candidates by distance, then by node ordinal
	if err := sortNeighbors(ctx, candidates); err != nil {
		return neighborSelection{}, err
	}
	invalidateDuplicateVerification(candidates)
	selectedCapacity := 0
	if len(candidates) > 0 {
		selectedCapacity = limit
	}
	selected := prepareEmptyBuffer(selectedBuffer, selectedCapacity)
	var rejected []buildNeighbor
	if fillFromRejected {
		rejected = prepareEmptyBuffer(b.workspace.rejectedNeighbors, len(candidates))
		defer func() {
			b.workspace.rejectedNeighbors = rejected[:0]
		}()
	}
	// temporary bitmap to track which existing neighbors have been verified, to avoid redundant distance checks
	var previouslyVerified [maxVerifiedLinkWords]uint64

	var distanceChecks, skippedChecks uint64
	// reject candidates already represented by a selected, closer neighbor. This
	// preserves links into different regions instead of only the nearest cluster.
	work := 0
	for _, candidate := range candidates {
		if err := periodicContextError(ctx, work); err != nil {
			return neighborSelection{}, err
		}
		work++

		// a diverse candidate is a candidate
		// that is not closer to any of the already selected neighbors than it is to the target node
		diverse := true
		for existingIndex, existing := range selected {
			if err := periodicContextError(ctx, work); err != nil {
				return neighborSelection{}, err
			}
			work++
			// this pair already passed diversification during an earlier neighbor selection
			// for the same target node and level.
			// the vectors do not change during build, so repeating the distance check
			// would give the same result.
			if candidate.verified && verifiedBit(previouslyVerified[:], existingIndex) {
				skippedChecks++
				continue
			}
			distanceChecks++
			// if current candidate closer to the existing neighbor than the target node, reject it
			if distanceNodes(b.vectors, candidate.node, existing.node) < candidate.distance {
				diverse = false
				break
			}
		}
		if diverse {
			if candidate.verified {
				setVerifiedBit(previouslyVerified[:], len(selected))
			}
			selected = append(selected, buildNeighbor{
				node:     candidate.node,
				distance: candidate.distance,
			})
			if len(selected) == limit {
				return neighborSelection{
					neighbors:      selected,
					verifiedCount:  len(selected),
					distanceChecks: distanceChecks,
					skippedChecks:  skippedChecks,
				}, ctx.Err()
			}
		} else {
			if fillFromRejected {
				rejected = append(rejected, buildNeighbor{
					node:     candidate.node,
					distance: candidate.distance,
				})
			}
		}
	}
	verifiedCount := len(selected)
	// fill unused slots only after choosing diverse neighbors. This may
	// increase graph degree and recall, at the cost of more traversed links.
	for i, neighbor := range rejected {
		if err := periodicContextError(ctx, i); err != nil {
			return neighborSelection{}, err
		}
		if len(selected) == limit {
			break
		}
		selected = append(selected, neighbor)
	}
	return neighborSelection{
		neighbors:      selected,
		verifiedCount:  verifiedCount,
		distanceChecks: distanceChecks,
		skippedChecks:  skippedChecks,
	}, ctx.Err()
}

// addReverseLink adds existingNode → newNode. If existingNode is full, its
// links are selected again using distances from existingNode.
func (b *buildState) addReverseLink(ctx context.Context, existingNode, newNode nodeOrdinal, level int) error {
	existingLinks := b.graph.nodes[existingNode].links[level]
	candidates := prepareEmptyBuffer(b.workspace.reverseLinkCandidates, len(existingLinks)+1)
	for i, link := range existingLinks {
		if err := periodicContextError(ctx, i); err != nil {
			return err
		}
		candidates = append(candidates, candidate{
			node:     link.node,
			distance: link.distance,
			verified: b.linkVerified(existingNode, level, i),
		})
	}
	candidates = append(candidates, candidate{node: newNode, distance: distanceNodes(b.vectors, existingNode, newNode)})
	// the maximum number of links allowed for a node is determined by the level
	// base level (level 0) allows for twice as many links as higher levels
	limit := b.config.MaxNeighbors
	if level == 0 {
		limit *= 2
	}
	closestNeighbors := existingLinks
	verifiedCount := 0
	// if the number of candidates exceeds the limit, we select the closest neighbors
	if len(candidates) > limit {
		// The old links are already copied into candidates. Selection can safely
		// overwrite their backing array while building the replacement list.
		selection, err := b.selectNeighbors(ctx, candidates, limit, false, existingLinks)
		if err != nil {
			return err
		}
		closestNeighbors = selection.neighbors
		verifiedCount = selection.verifiedCount
		b.workspace.reverseDistanceChecks += selection.distanceChecks
		b.workspace.reverseSkippedChecks += selection.skippedChecks
	} else {
		// if the number of candidates is within the limit, we sort them and keep all
		if err := sortNeighbors(ctx, candidates); err != nil {
			return err
		}
		if cap(closestNeighbors) < limit {
			// Reserve the complete level capacity once. Repeated exact-size growth
			// here previously reallocated the same node's links for every reverse
			// edge added before it reached the level limit.
			closestNeighbors = make([]buildNeighbor, len(candidates), limit)
		} else {
			closestNeighbors = closestNeighbors[:len(candidates)]
		}
		// Preserve each candidate's owner-relative distance in the mutable graph.
		for i := range candidates {
			closestNeighbors[i] = buildNeighbor{
				node:     candidates[i].node,
				distance: candidates[i].distance,
			}
		}
	}
	b.graph.nodes[existingNode].links[level] = closestNeighbors
	if len(candidates) > limit {
		b.setVerifiedPrefix(existingNode, level, verifiedCount)
	} else {
		b.setVerifiedCandidates(existingNode, level, candidates)
	}
	b.workspace.reverseLinkCandidates = candidates[:0]
	return ctx.Err()
}

func (b *buildState) linkVerified(node nodeOrdinal, level, linkIndex int) bool {
	return verifiedBit(b.verifiedLinkBitsAtLevel(node, level), linkIndex)
}

func (b *buildState) setVerifiedPrefix(node nodeOrdinal, level, count int) {
	bits := b.ensureVerifiedLinkBitsAtLevel(node, level)
	clear(bits)
	for index := 0; index < count; index++ {
		setVerifiedBit(bits, index)
	}
}

func (b *buildState) setVerifiedCandidates(node nodeOrdinal, level int, candidates []candidate) {
	bits := b.ensureVerifiedLinkBitsAtLevel(node, level)
	clear(bits)
	for index, candidate := range candidates {
		if candidate.verified {
			setVerifiedBit(bits, index)
		}
	}
}

func (b *buildState) clearVerifiedLinks(node nodeOrdinal, level int) {
	clear(b.verifiedLinkBitsAtLevel(node, level))
}

func (b *buildState) ensureVerifiedLinkBitsAtLevel(node nodeOrdinal, level int) []uint64 {
	bits := b.verifiedLinkBitsAtLevel(node, level)
	if len(bits) != 0 {
		return bits
	}
	mutable := &b.graph.nodes[node]
	mutable.verifiedLinkBits = make([]uint64, verifiedLinkStorageWords(b.config.MaxNeighbors, int(mutable.level)))
	return b.verifiedLinkBitsAtLevel(node, level)
}

func (b *buildState) verifiedLinkBitsAtLevel(node nodeOrdinal, level int) []uint64 {
	bits := b.graph.nodes[node].verifiedLinkBits
	offset := 0
	if level > 0 {
		offset = verifiedLinkWordCount(b.config.MaxNeighbors, 0) + (level-1)*verifiedLinkWordCount(b.config.MaxNeighbors, 1)
	}
	end := offset + verifiedLinkWordCount(b.config.MaxNeighbors, level)
	if end > len(bits) {
		return nil
	}
	return bits[offset:end]
}
