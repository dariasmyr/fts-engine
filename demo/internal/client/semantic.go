package client

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	"github.com/dariasmyr/fts-engine/demo/internal/config"
	"github.com/dariasmyr/fts-engine/demo/internal/domain/models"
	"github.com/dariasmyr/fts-engine/integrations/llamacpp"
	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

type semanticRuntime struct {
	client embedding.Client

	service        *service.Service
	loadedFromDisk bool
	openOptions    service.OpenOptions
	readOnly       bool
	batch          service.BatchOptions
	checkpointDocs int
	compaction     config.SemanticCompactionConfig
}

func (s *semanticRuntime) resolveSaveError(ctx context.Context, err error) error {
	if !errors.Is(err, index.ErrIndeterminate) && !errors.Is(err, index.ErrStaleGeneration) {
		return err
	}
	s.service = nil
	loaded, loadErr := service.Open(ctx, s.client, s.openOptions)
	if loadErr != nil {
		return errors.Join(err, fmt.Errorf("reload CURRENT: %w", loadErr))
	}
	if loaded == nil {
		return errors.Join(err, errors.New("reload did not restore a model-backed service"))
	}
	s.service, s.loadedFromDisk = loaded, true
	return fmt.Errorf("reloaded CURRENT generation %d after uncertain write: %w", loaded.Statistics().Storage.Generation.ID, err)
}

func generationID(stats service.Statistics) uint64 {
	if stats.Storage == nil {
		return 0
	}
	return stats.Storage.Generation.ID
}

func connect(ctx context.Context, cfg config.SemanticConfig) (embedding.Client, error) {
	return llamacpp.New(ctx, llamacpp.Config{
		BaseURL: cfg.LlamaURL, Model: cfg.Model, Revision: cfg.LlamaRevision,
		Dimensions: cfg.Dimensions, ContextTokens: cfg.ContextTokens,
		DocumentPrefix: cfg.DocumentPrefix, QueryPrefix: cfg.QueryPrefix,
	})
}

func semanticOpenOptions(p config.SemanticPersistenceConfig) service.OpenOptions {
	opts := service.OpenOptions{Path: p.Path, Limits: index.Limits{MaxFileBytes: p.MaxFileBytes, MaxLoadBytes: p.MaxLoadBytes}}
	if p.Quantize {
		opts.Representation = vector.Int8
	}
	return opts
}

func newSemanticRuntime(ctx context.Context, log *slog.Logger, cfg config.SemanticConfig, client embedding.Client) (*semanticRuntime, error) {
	p := cfg.Persistence
	runtimeState := &semanticRuntime{
		client: client,
		batch: service.BatchOptions{
			Workers: cfg.Workers, DocumentBatch: cfg.DocumentBatch, EmbedBatch: cfg.EmbedBatch,
		},
		checkpointDocs: cfg.CheckpointDocuments,
		openOptions:    semanticOpenOptions(p),
		compaction:     cfg.Compaction,
	}
	if p.Enabled && p.LoadOnStart {
		if _, statErr := os.Lstat(filepath.Join(p.Path, "CURRENT")); statErr == nil {
			loaded, loadErr := service.Open(ctx, client, runtimeState.openOptions)
			if loadErr != nil {
				return nil, fmt.Errorf("load semantic index: %w", loadErr)
			}
			runtimeState.service = loaded
			runtimeState.readOnly = !p.SaveOnBuild
			if runtimeState.readOnly {
				log.Warn("Semantic save_on_build is false: existing index requires complete corpus coverage; writes disabled")
			}
			runtimeState.loadedFromDisk = true
			log.Info("Loaded semantic index", "path", cfg.Persistence.Path, "generation", loaded.Statistics().Storage.Generation.ID)
			return runtimeState, nil
		} else if !os.IsNotExist(statErr) {
			return nil, fmt.Errorf("inspect semantic persistence: %w", statErr)
		}
	}

	serviceConfig, err := service.DefaultConfig(client.Model())
	if err != nil {
		return nil, fmt.Errorf("create semantic config: %w", err)
	}
	if cfg.Chunking != nil {
		serviceConfig.Pipeline.Chunking = cfg.Chunking.Config()
	}
	serviceConfig.Index.Operational.Capacity.MaxLiveVectors = cfg.MaxLiveVectors
	serviceConfig.Index.Build.MaxNeighbors = cfg.Build.MaxNeighbors
	serviceConfig.Index.Representation = runtimeState.openOptions.Representation
	serviceConfig.Index.Build.EfConstruction = cfg.Build.EfConstruction
	serviceConfig.Index.Operational.Capacity.MaxStaleVectors = cfg.MaxLiveVectors
	if p.Enabled && p.SaveOnBuild {
		if err := os.MkdirAll(filepath.Dir(p.Path), 0o755); err != nil {
			return nil, fmt.Errorf("create semantic persistence parent: %w", err)
		}
		serviceConfig.Persistence = &service.PersistenceConfig{Path: p.Path, Limits: runtimeState.openOptions.Limits}
	} else if p.Enabled {
		log.Warn("Semantic save_on_build is false: building in RAM without checkpoints")
	}
	semanticService, err := service.New(ctx, client, serviceConfig)
	if err != nil {
		return nil, fmt.Errorf("create semantic service: %w", err)
	}
	runtimeState.service = semanticService
	return runtimeState, nil
}

func populateSemanticDocuments(
	ctx context.Context,
	log *slog.Logger,
	runtimeState *semanticRuntime,
	documents []models.Document,
) error {
	if runtimeState == nil || runtimeState.service == nil {
		return nil
	}

	committedIDs, err := runtimeState.service.DocumentIDs(ctx)
	if err != nil {
		return fmt.Errorf("inspect committed semantic documents: %w", err)
	}
	existingIDs := make(map[document.ID]struct{}, len(committedIDs))
	for _, documentID := range committedIDs {
		existingIDs[documentID] = struct{}{}
	}
	missing := make([]models.Document, 0, len(documents)-min(len(documents), len(existingIDs)))
	for _, doc := range documents {
		if strings.TrimSpace(doc.Title) == "" && strings.TrimSpace(doc.Abstract) == "" && strings.TrimSpace(doc.Extract) == "" {
			continue
		}
		if _, exists := existingIDs[document.ID(doc.ID)]; !exists {
			missing = append(missing, doc)
		}
		delete(existingIDs, document.ID(doc.ID))
	}
	if len(existingIDs) > 0 {
		return errors.New("semantic index contains documents outside this corpus; use a new directory")
	}
	initial := runtimeState.service.Statistics()
	if len(committedIDs) > 0 {
		log.Info("Resuming semantic indexing",
			"committed_documents", len(committedIDs),
			"remaining_documents", len(missing),
			"generation", generationID(initial),
		)
	}
	if len(missing) == 0 {
		log.Info("Semantic index already covers the corpus", "documents", len(committedIDs))
		return nil
	}

	checkpointSize := len(missing)
	durable := initial.Storage != nil
	if durable {
		if runtimeState.readOnly {
			return errors.New("semantic index.save_on_build is false: cannot add missing documents to an opened index")
		}
		checkpointSize = runtimeState.checkpointDocs
	}

	indexed := 0
	opts := runtimeState.batch
	for offset := 0; offset < len(missing); offset += checkpointSize {
		end := min(offset+checkpointSize, len(missing))
		opts.OnProgress = func(completed int) {
			previous := indexed
			indexed = offset + completed
			if indexed/10_000 != previous/10_000 {
				log.Info("Semantic embedding progress",
					"documents", len(committedIDs)+indexed,
					"embedded_this_run", indexed,
				)
			}
		}
		if err := addSemanticGroup(ctx, runtimeState.service, missing[offset:end], opts); err != nil {
			return fmt.Errorf("embed semantic document after %d new documents: %w", indexed, err)
		}
		if err := runtimeState.service.Commit(ctx); err != nil {
			return fmt.Errorf("commit semantic checkpoint: %w", runtimeState.resolveSaveError(ctx, err))
		}
		if durable {
			if _, pruneErr := index.Prune(ctx, runtimeState.openOptions.Path, index.PruneOptions{
				RetainGenerations: max(2, runtimeState.compaction.RetainGenerations),
				Limits:            runtimeState.openOptions.Limits,
			}); pruneErr != nil {
				log.Warn("Could not prune old semantic generations", "error", pruneErr)
			}
		}

		stats := runtimeState.service.Statistics()
		message := "Semantic index committed in memory"
		if durable {
			message = "Semantic index saved"
		}
		log.Info(message,
			"documents", stats.Documents,
			"vectors", stats.LiveVectors,
			"segments", stats.Segments,
			"generation", generationID(stats),
		)
	}

	return nil
}

func addSemanticGroup(ctx context.Context, svc *service.Service, group []models.Document, opts service.BatchOptions) error {
	docs := make([]document.Document, len(group))
	for i, doc := range group {
		docs[i] = semanticDocument(doc)
	}
	return svc.AddDocumentsParallel(ctx, docs, opts)
}

func semanticDocument(doc models.Document) document.Document {
	parts := make([]string, 0, 3)
	for _, text := range []string{doc.Title, doc.Abstract, doc.Extract} {
		if text = strings.TrimSpace(text); text != "" {
			parts = append(parts, text)
		}
	}
	return document.Document{
		ID: document.ID(doc.ID),
		Fields: map[string]document.FieldData{
			"content": {Text: strings.Join(parts, "\n")},
		},
	}
}
