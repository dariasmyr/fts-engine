package index

import (
	"fmt"
	"unicode/utf8"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
)

// ChunkID identifies a source chunk within its document.
type ChunkID string

// Ref identifies the source of an embedding. It does not own source text.
type Ref struct {
	ID        ChunkID
	DocID     document.ID
	Field     string
	Ordinal   uint32
	StartByte uint64
	EndByte   uint64
}

// ChunkEmbedding couples source-chunk metadata with one raw finite embedding.
// Index validates, copies, and normalizes the embedding to unit length.
type ChunkEmbedding struct {
	Ref       Ref
	Embedding []float32
}

func validateDocID(id document.ID) error {
	if id == "" {
		return fmt.Errorf("%w: empty ID", ErrInvalidDocID)
	}
	if !utf8.ValidString(string(id)) {
		return fmt.Errorf("%w: %w", ErrInvalidDocID, ErrInvalidUTF8)
	}
	return nil
}

// ValidateMetadata verifies metadata that does not require source text.
func (r Ref) ValidateMetadata() error {
	if err := validateDocID(r.DocID); err != nil {
		return err
	}
	if r.ID == "" {
		return ErrInvalidChunkID
	}
	if r.Field == "" {
		return ErrInvalidField
	}
	if !utf8.ValidString(string(r.ID)) {
		return fmt.Errorf("%w: chunk ID", ErrInvalidUTF8)
	}
	if !utf8.ValidString(r.Field) {
		return fmt.Errorf("%w: field", ErrInvalidUTF8)
	}
	if r.StartByte > r.EndByte {
		return fmt.Errorf("%w: [%d,%d)", ErrInvalidRange, r.StartByte, r.EndByte)
	}
	return nil
}

// Validate verifies metadata and byte boundaries against the source field.
func (r Ref) Validate(text string) error {
	if err := r.ValidateMetadata(); err != nil {
		return err
	}
	if !utf8.ValidString(text) {
		return ErrInvalidUTF8
	}
	if r.EndByte > uint64(len(text)) {
		return fmt.Errorf("%w: [%d,%d) for %d bytes", ErrInvalidRange, r.StartByte, r.EndByte, len(text))
	}
	if (r.StartByte < uint64(len(text)) && !utf8.RuneStart(text[r.StartByte])) ||
		(r.EndByte < uint64(len(text)) && !utf8.RuneStart(text[r.EndByte])) {
		return fmt.Errorf("%w: range is not aligned to UTF-8 boundaries", ErrInvalidRange)
	}
	return nil
}
