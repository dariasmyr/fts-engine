package main

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/demo/internal/domain/models"
	"github.com/dariasmyr/fts-engine/demo/internal/utils"
	pkgfts "github.com/dariasmyr/fts-engine/v2/pkg/fts"
)

func runExperimentMode(ctx context.Context, log *slog.Logger, service *pkgfts.Service, semanticEngine *semanticRuntime, documents []models.Document) {
	startedAt := time.Now()
	memStats := utils.MeasureMemory(func() {
		for _, doc := range documents {
			_ = indexDocument(ctx, service, doc)
		}
	})
	duration := time.Since(startedAt)
	log.Info(fmt.Sprintf("Indexed %d documents in %v", len(documents), duration),
		"heapMB", memStats.HeapAlloc/1024/1024,
		"heapObjects", memStats.HeapObjects,
		"totalAllocMB", memStats.TotalAlloc/1024/1024,
	)
	if err := populateSemanticDocuments(ctx, log, semanticEngine, documents); err != nil {
		log.Error("semantic indexing experiment failed", "error", err)
		return
	}
	if _, err := runSemanticCompaction(ctx, log, semanticEngine); err != nil {
		log.Error("semantic compaction experiment failed", "error", err)
	}
}

func populateDocuments(rootCtx context.Context, ctx context.Context, log *slog.Logger, service *pkgfts.Service, documents []models.Document, documentsByID map[string]models.Document, skipIndexing bool) bool {
	for i := range documents {
		doc := documents[i]
		documentsByID[doc.ID] = doc
	}
	if skipIndexing {
		return false
	}

	for i := range documents {
		doc := documents[i]
		select {
		case <-rootCtx.Done():
			log.Info("Received shutdown signal, shutting down...")
			return true
		default:
			if err := indexDocument(ctx, service, doc); err != nil {
				log.Error("could not index document:", "error", err)
			}
		}
	}

	return false
}

func indexDocument(ctx context.Context, service *pkgfts.Service, doc models.Document) error {
	if service == nil {
		return fmt.Errorf("nil service")
	}
	fields := make(map[string]document.FieldData, 3)
	if doc.Title != "" {
		fields["title"] = document.FieldData{Text: doc.Title}
	}
	if doc.Abstract != "" {
		fields["abstract"] = document.FieldData{Text: doc.Abstract}
	}
	if doc.Extract != "" {
		fields["extract"] = document.FieldData{Text: doc.Extract}
	}
	if len(fields) == 0 {
		return nil
	}
	return service.Index(ctx, document.Document{
		ID:     document.ID(doc.ID),
		Fields: fields,
	})
}
