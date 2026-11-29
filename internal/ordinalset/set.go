// Package ordinalset provides immutable sets of vector ordinals.
package ordinalset

import (
	"errors"
	"fmt"
	"math/bits"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

var (
	ErrShrink              = errors.New("ordinalset: cannot shrink")
	ErrConflictingOrdinals = errors.New("ordinalset: ordinal cannot be both allowed and disallowed")
	ErrOutOfRange          = errors.New("ordinalset: ordinal out of range")
)

const bitSetBlockWords = 64

// Set is an immutable set of allowed ordinals. Snapshots share fixed-size word
// blocks; updates copy only the block table and changed blocks, never storage
// held by concurrent readers.
type Set struct {
	ordinalCount uint32
	blocks       [][]uint64
	allowedCount int
}

// New returns a set containing the supplied ordinals.
func New(ordinalCount uint32, allowed ...vector.Ordinal) (Set, error) {
	set := Set{ordinalCount: ordinalCount, blocks: makeSetBlocks(ordinalCount)}
	for _, ord := range allowed {
		if uint32(ord) >= ordinalCount {
			return Set{}, fmt.Errorf("%w: %d >= %d", ErrOutOfRange, ord, ordinalCount)
		}
		block, word, mask := bitLocation(ord)
		if set.blocks[block][word]&mask == 0 {
			set.blocks[block][word] |= mask
			set.allowedCount++
		}
	}
	return set, nil
}

// Full returns a set containing every ordinal below ordinalCount.
func Full(ordinalCount uint32) Set {
	set := Set{ordinalCount: ordinalCount, blocks: makeSetBlocks(ordinalCount), allowedCount: int(ordinalCount)}
	words := wordCount(ordinalCount)
	for i := range words {
		block, word := wordBlock(i)
		set.blocks[block][word] = ^uint64(0)
	}
	if remainder := ordinalCount % 64; remainder != 0 {
		block, word := wordBlock(words - 1)
		set.blocks[block][word] = (uint64(1) << remainder) - 1
	}
	return set
}

// FromWords restores a Set from 64-bit words. Each word stores the
// state of 64 consecutive ordinals. The values are copied, so changing words
// after this call does not change the returned Set. Unused bits in the last
// word must be zero.
func FromWords(ordinalCount uint32, words []uint64) (Set, error) {
	if err := ValidateWords(ordinalCount, words); err != nil {
		return Set{}, err
	}
	set := Set{ordinalCount: ordinalCount, blocks: makeSetBlocks(ordinalCount)}
	for i, wordValue := range words {
		block, word := wordBlock(i)
		set.blocks[block][word] = wordValue
		set.allowedCount += bits.OnesCount64(wordValue)
	}
	return set, nil
}

// ValidateWords checks the flat representation without allocating a Set.
func ValidateWords(ordinalCount uint32, words []uint64) error {
	if len(words) != wordCount(ordinalCount) {
		return fmt.Errorf("ordinalset: word count mismatch: got %d, want %d", len(words), wordCount(ordinalCount))
	}
	if len(words) > 0 && ordinalCount%64 != 0 {
		// With 130 ordinals, the last word may use only bits 0 and 1 for ordinals
		// 128 and 129.
		validMask := (uint64(1) << (ordinalCount % 64)) - 1
		// Bits outside validMask do not belong to the Set.
		if words[len(words)-1]&^validMask != 0 {
			return errors.New("ordinalset: non-zero trailing bits")
		}
	}
	return nil
}

// AllowsWord reports membership in flat words; out-of-range words are absent.
func AllowsWord(words []uint64, ord vector.Ordinal) bool {
	i := uint32(ord) / 64
	return uint64(i) < uint64(len(words)) && words[i]&(uint64(1)<<(uint32(ord)%64)) != 0
}

// TotalOrdinalCount returns the number of ordinal positions represented by s.
func (s Set) TotalOrdinalCount() uint32 { return s.ordinalCount }

// AllowedOrdinalCount returns the number of ordinals contained in s.
func (s Set) AllowedOrdinalCount() int { return s.allowedCount }

// SnapshotWords returns a canonical copy ordered by increasing ordinal.
func (s Set) SnapshotWords() []uint64 {
	words := make([]uint64, wordCount(s.ordinalCount))
	for i := range words {
		block, word := wordBlock(i)
		words[i] = s.blocks[block][word]
	}
	return words
}

// Allows reports whether ord is marked as allowed. It returns false when ord is
// outside the range described by the Set.
func (s Set) Allows(ord vector.Ordinal) bool {
	if uint32(ord) >= s.ordinalCount {
		return false
	}
	block, word, mask := bitLocation(ord)
	// Checking the block and word is safe because we already verified that ord is in range.
	// Return true if the bit is set, false otherwise.
	return s.blocks[block][word]&mask != 0
}

// WithChanges grows the number of ordinal positions and applies all changes with one copy.
// Newly added ordinals are disallowed unless listed in allowed.
func (s Set) WithChanges(ordinalCount uint32, allowed, disallowed []vector.Ordinal) (Set, error) {
	if ordinalCount < s.ordinalCount {
		return Set{}, fmt.Errorf("%w: %d < %d", ErrShrink, ordinalCount, s.ordinalCount)
	}
	changes := make(map[vector.Ordinal]bool, len(allowed)+len(disallowed))
	for _, ord := range allowed {
		if uint32(ord) >= ordinalCount {
			return Set{}, fmt.Errorf("%w: %d >= %d", ErrOutOfRange, ord, ordinalCount)
		}
		changes[ord] = true
	}
	for _, ord := range disallowed {
		if uint32(ord) >= ordinalCount {
			return Set{}, fmt.Errorf("%w: %d >= %d", ErrOutOfRange, ord, ordinalCount)
		}
		if changes[ord] {
			return Set{}, fmt.Errorf("%w: %d", ErrConflictingOrdinals, ord)
		}
		changes[ord] = false
	}

	next := s.cloneStructure(ordinalCount)
	copied := make([]bool, len(next.blocks))
	for block := len(s.blocks); block < len(next.blocks); block++ {
		copied[block] = true
	}
	touched := make([]int, 0, min(len(changes), len(s.blocks)))
	for ord, value := range changes {
		block, word, mask := bitLocation(ord)
		current := next.blocks[block][word]&mask != 0
		if current != value && !copied[block] {
			copied[block] = true
			touched = append(touched, block)
		}
	}
	blockCopies := make([]uint64, len(touched)*bitSetBlockWords)
	for i, block := range touched {
		copyStart := i * bitSetBlockWords
		copyEnd := copyStart + bitSetBlockWords
		copy(blockCopies[copyStart:copyEnd], next.blocks[block])
		next.blocks[block] = blockCopies[copyStart:copyEnd]
	}
	for ord, value := range changes {
		block, word, mask := bitLocation(ord)
		current := next.blocks[block][word]&mask != 0
		if current == value {
			continue
		}
		if value {
			next.blocks[block][word] |= mask
			next.allowedCount++
		} else {
			next.blocks[block][word] &^= mask
			next.allowedCount--
		}
	}
	return next, nil
}

func wordCount(ordinalCount uint32) int {
	return int((uint64(ordinalCount) + 63) / 64)
}

func makeSetBlocks(ordinalCount uint32) [][]uint64 {
	words := wordCount(ordinalCount)
	// One block stores 64 words, so we need (words + 63) / 64 blocks to cover all words.
	blocks := make([][]uint64, (words+bitSetBlockWords-1)/bitSetBlockWords)
	storage := make([]uint64, len(blocks)*bitSetBlockWords)
	for i := range blocks {
		start := i * bitSetBlockWords
		blocks[i] = storage[start : start+bitSetBlockWords]
	}
	return blocks
}

func (s Set) cloneStructure(ordinalCount uint32) Set {
	blockCount := (wordCount(ordinalCount) + bitSetBlockWords - 1) / bitSetBlockWords
	blocks := make([][]uint64, blockCount)
	copy(blocks, s.blocks)
	storage := make([]uint64, (len(blocks)-len(s.blocks))*bitSetBlockWords)
	for i := len(s.blocks); i < len(blocks); i++ {
		start := (i - len(s.blocks)) * bitSetBlockWords
		blocks[i] = storage[start : start+bitSetBlockWords]
	}
	return Set{ordinalCount: ordinalCount, blocks: blocks, allowedCount: s.allowedCount}
}

func bitLocation(ord vector.Ordinal) (int, int, uint64) {
	value := uint32(ord)
	wordIndex := int(value / 64)
	block, word := wordBlock(wordIndex)
	return block, word, uint64(1) << (value % 64)
}

func wordBlock(wordIndex int) (int, int) {
	return wordIndex / bitSetBlockWords, wordIndex % bitSetBlockWords
}
