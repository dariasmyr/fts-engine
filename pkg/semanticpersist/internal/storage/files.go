package storage

import "github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage/internal/files"

type (
	Layout   = files.Layout
	Limits   = files.Limits
	Settings = files.Settings
)

func NewSettings(limits Limits) (Settings, error) { return files.NewSettings(limits) }
func DefaultLimits() Limits                       { return files.DefaultLimits() }

// NewLayout is also used by the persistence integration tests to inspect the store.
func NewLayout(root string) Layout { return files.NewLayout(root) }

// CorruptMissingReference classifies absent files named by an existing record.
func CorruptMissingReference(err error) error { return files.CorruptMissingReference(err) }
