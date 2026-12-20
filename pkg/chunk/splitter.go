package chunk

import (
	"fmt"
	"strings"
	"unicode/utf8"
)

// Config configures deterministic byte-range splitting.
type Config struct {
	TargetBytes int
	// MaxBytes is a strict upper bound for every returned range. Split returns
	// ErrRuneExceedsMaxBytes when one UTF-8 rune cannot fit without being split.
	MaxBytes     int
	OverlapBytes int
}

func (d Config) Validate() error {
	switch {
	case d.TargetBytes <= 0:
		return fmt.Errorf("%w: TargetBytes=%d (min 1)", ErrInvalidSplitConfig, d.TargetBytes)
	case d.MaxBytes < d.TargetBytes:
		return fmt.Errorf("%w: MaxBytes=%d below TargetBytes=%d", ErrInvalidSplitConfig, d.MaxBytes, d.TargetBytes)
	case d.OverlapBytes < 0 || d.OverlapBytes >= d.TargetBytes:
		return fmt.Errorf("%w: OverlapBytes=%d (0 <= overlap < TargetBytes=%d)", ErrInvalidSplitConfig, d.OverlapBytes, d.TargetBytes)
	}
	return nil
}

// Splitter produces half-open, UTF-8-aligned byte ranges.
type Splitter struct {
	config Config
}

func NewSplitter(config Config) (*Splitter, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	return &Splitter{config: config}, nil
}

// Config returns the immutable configuration used by the splitter.
func (s *Splitter) Config() Config { return s.config }

// Split prefers paragraph boundaries near the target and falls back to
// UTF-8-safe overlapping byte windows. It never retains source text.
func (s *Splitter) Split(text string) ([]Range, error) {
	if s.config.TargetBytes <= 0 {
		return nil, s.config.Validate()
	}
	if text == "" {
		return []Range{}, nil
	}
	if !utf8.ValidString(text) {
		return nil, ErrInvalidUTF8
	}
	if len(text) <= s.config.TargetBytes {
		whole, err := Whole(text)
		if err != nil {
			return nil, err
		}
		return []Range{whole}, nil
	}
	ranges := make([]Range, 0, len(text)/s.config.TargetBytes+1)
	for start := 0; start < len(text); {
		end := s.chooseEnd(text, start)
		if end <= start {
			return nil, fmt.Errorf("%w: no progress at byte %d", ErrInvalidSplitConfig, start)
		}
		if end-start > s.config.MaxBytes {
			return nil, fmt.Errorf("%w: byte %d, size=%d, MaxBytes=%d", ErrRuneExceedsMaxBytes, start, end-start, s.config.MaxBytes)
		}
		ranges = append(ranges, Range{StartByte: start, EndByte: end})
		if end == len(text) {
			break
		}
		next := end - min(s.config.OverlapBytes, end-start-1)
		for next < len(text) && !utf8.RuneStart(text[next]) {
			next++
		}
		start = next
	}
	return ranges, nil
}

// chooseEnd prefers the first paragraph boundary between target and maximum.
// If there is none, it uses the last paragraph boundary before target, then
// falls back to a UTF-8-safe cut near target.
func (s *Splitter) chooseEnd(text string, start int) int {
	target := min(start+s.config.TargetBytes, len(text))
	maximum := min(start+s.config.MaxBytes, len(text))
	if maximum == len(text) {
		return len(text)
	}

	if relative := strings.Index(text[target:maximum], "\n\n"); relative >= 0 {
		return utf8Boundary(text, target+relative+2, start)
	}
	if relative := strings.LastIndex(text[start:target], "\n\n"); relative > 0 {
		return utf8Boundary(text, start+relative+2, start)
	}
	return utf8Boundary(text, target, start)
}

// utf8Boundary adjusts desired to a rune boundary. It normally rounds backward
// to keep the chunk within its target. If that would produce end == start
// because desired falls inside the first rune, it rounds forward to the end of
// that rune so Split can make progress. text is valid UTF-8 and start is already
// a rune boundary.
func utf8Boundary(text string, desired, start int) int {
	if desired >= len(text) {
		return len(text)
	}
	if utf8.RuneStart(text[desired]) {
		return desired
	}

	backward := desired
	for backward > start && !utf8.RuneStart(text[backward]) {
		backward--
	}
	if backward > start {
		return backward
	}

	forward := desired
	for forward < len(text) && !utf8.RuneStart(text[forward]) {
		forward++
	}
	return forward
}
