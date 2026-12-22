package client

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/dariasmyr/fts-engine/demo/internal/config"
	"github.com/dariasmyr/fts-engine/demo/internal/domain/models"
	"github.com/dariasmyr/fts-engine/integrations/ollama"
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
	workers        int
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
	opts := ollama.Config{
		BaseURL:  cfg.Ollama.BaseURL,
		Model:    cfg.Ollama.Model,
		Truncate: cfg.Ollama.Truncate,
	}
	if cfg.Ollama.Dimensions != nil {
		opts.Dimensions = *cfg.Ollama.Dimensions
	}
	opts.DocumentPrefix, opts.QueryPrefix = cfg.Ollama.Prefixes()
	client, err := ollama.New(ctx, opts)
	if err != nil {
		return nil, fmt.Errorf("connect to Ollama embedding model: %w", err)
	}

	return client, nil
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
		client:         client,
		workers:        cfg.Workers,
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
	// Byte windows for the English Wikipedia demo. Open uses the stored splitter.
	serviceConfig.Pipeline.Chunking = cfg.ChunkConfig()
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

	var indexed atomic.Int64
	for offset := 0; offset < len(missing); offset += checkpointSize {
		end := min(offset+checkpointSize, len(missing))
		if err := embedSemanticBatch(
			ctx, log, runtimeState, missing[offset:end], int64(len(committedIDs)), &indexed,
		); err != nil {
			return err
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
		log.Info("Semantic checkpoint committed",
			"documents", stats.Documents,
			"live_vectors", stats.LiveVectors,
			"generation", generationID(stats),
		)
	}

	return nil
}

func embedSemanticBatch(
	ctx context.Context,
	log *slog.Logger,
	runtimeState *semanticRuntime,
	documents []models.Document,
	previouslyCommitted int64,
	indexed *atomic.Int64,
) error {
	workerCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	jobs := make(chan models.Document)
	var firstErr error
	var errOnce sync.Once
	var workers sync.WaitGroup
	for range runtimeState.workers {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for doc := range jobs {
				if err := addSemanticDocument(workerCtx, runtimeState.service, doc); err != nil {
					errOnce.Do(func() {
						firstErr = err
						cancel()
					})
					return
				}
				count := indexed.Add(1)
				if count%10_000 == 0 {
					log.Info("Semantic embedding progress",
						"documents", previouslyCommitted+count,
						"embedded_this_run", count,
					)
				}
			}
		}()
	}

sendLoop:
	for _, doc := range documents {
		select {
		case <-workerCtx.Done():
			break sendLoop
		case jobs <- doc:
		}
	}
	close(jobs)
	workers.Wait()
	if firstErr != nil {
		return fmt.Errorf("embed semantic document after %d new documents: %w", indexed.Load(), firstErr)
	}
	return workerCtx.Err()
}

func addSemanticDocument(ctx context.Context, semanticService *service.Service, doc models.Document) error {
	parts := make([]string, 0, 3)
	for _, text := range []string{doc.Title, doc.Abstract, doc.Extract} {
		if text = strings.TrimSpace(text); text != "" {
			parts = append(parts, text)
		}
	}
	if len(parts) == 0 {
		return nil
	}
	return semanticService.AddDocument(ctx, document.Document{
		ID: document.ID(doc.ID),
		Fields: map[string]document.FieldData{
			"content": {Text: strings.Join(parts, "\n")},
		},
	})
}
