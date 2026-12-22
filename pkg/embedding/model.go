package embedding

import (
	"fmt"
	"strings"
)

// Model identifies one immutable embedding vector space and its input contract.
// Clients copy Model at construction, so later changes to the caller's value do
// not change the model bound to a client.
type Model struct {
	ID         string
	Revision   string
	Dimensions int
	// ContextTokens is the provider's context window, or zero if unknown.
	// It is part of the persisted model contract; zero is not a wildcard.
	ContextTokens  int
	DocumentPrefix string
	QueryPrefix    string
}

// Validate reports whether the model contains a stable identity and all hard
// capabilities required to validate embedding requests and responses.
func (m Model) Validate() error {
	switch {
	case strings.TrimSpace(m.ID) == "":
		return fmt.Errorf("%w: empty ID", ErrInvalidModel)
	case strings.TrimSpace(m.Revision) == "":
		return fmt.Errorf("%w: empty Revision", ErrInvalidModel)
	case m.Dimensions <= 0:
		return fmt.Errorf("%w: Dimensions=%d (min 1)", ErrInvalidModel, m.Dimensions)
	case m.ContextTokens < 0:
		return fmt.Errorf("%w: ContextTokens=%d (min 0)", ErrInvalidModel, m.ContextTokens)
	}
	return nil
}
