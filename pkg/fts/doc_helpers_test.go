package fts

import (
	"context"

	"github.com/tryemys/emys/v2/pkg/document"
)

func defaultDoc(id document.ID, content string) document.Document {
	return document.Document{
		ID: id,
		Fields: map[string]document.FieldData{
			document.DefaultField: {Text: content},
		},
	}
}

func indexDefaultDoc(ctx context.Context, svc *Service, id document.ID, content string) error {
	return svc.Index(ctx, defaultDoc(id, content))
}

func updateDefaultDoc(ctx context.Context, svc *Service, id document.ID, content string) error {
	return svc.Update(ctx, defaultDoc(id, content))
}
