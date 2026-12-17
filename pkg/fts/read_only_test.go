package fts

import (
	"context"
	"strings"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
)

type searchOnlyIndex struct{}

func (searchOnlyIndex) Search(string) ([]Posting, error) { return nil, nil }

func TestServiceRejectsIndexingIntoReadOnlyIndex(t *testing.T) {
	service := New(searchOnlyIndex{}, WordKeys)
	err := service.Index(context.Background(), document.Document{
		ID: "doc-1",
		Fields: map[string]document.FieldData{
			document.DefaultField: {Value: "alpha"},
		},
	})
	if err == nil || !strings.Contains(err.Error(), "index is read-only") {
		t.Fatalf("Index() error = %v, want read-only error", err)
	}
}
