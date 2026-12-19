package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/demo/internal/config"
	"github.com/dariasmyr/fts-engine/demo/internal/domain/models"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding/ollama"

	semanticpersist "github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence"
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
	if !errors.Is(err, semanticpersist.ErrIndeterminate) {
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

func buildSemanticRuntime(ctx context.Context, log *slog.Logger, cfg config.SemanticConfig) (*semanticRuntime, error) {
	if !cfg.Enabled {
		return nil, nil
	}

	client, err := ollama.New(ctx, ollama.Config{
		BaseURL:        cfg.Ollama.BaseURL,
		Model:          cfg.Ollama.Model,
		Dimensions:     cfg.Ollama.Dimensions,
		ContextTokens:  cfg.Ollama.ContextTokens,
		DocumentPrefix: cfg.Ollama.DocumentPrefix,
		QueryPrefix:    cfg.Ollama.QueryPrefix,
		Truncate:       cfg.Ollama.Truncate,
	})
	if err != nil {
		return nil, fmt.Errorf("connect to Ollama embedding model: %w", err)
	}

	return newSemanticRuntime(ctx, log, cfg, client)
}

func newSemanticRuntime(ctx context.Context, log *slog.Logger, cfg config.SemanticConfig, client embedding.Client) (*semanticRuntime, error) {
	p := cfg.Persistence
	runtimeState := &semanticRuntime{
		client:         client,
		workers:        cfg.Workers,
		checkpointDocs: cfg.CheckpointDocuments,
		openOptions: service.OpenOptions{
			Path:   p.Path,
			Limits: semanticpersist.Limits{MaxFileBytes: p.MaxFileBytes, MaxLoadBytes: p.MaxLoadBytes},
		},
		compaction: cfg.Compaction,
	}
	if p.Quantize {
		runtimeState.openOptions.Representation = vector.Int8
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

	startedAt := time.Now()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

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
		if _, exists := existingIDs[document.ID(doc.ID)]; !exists {
			missing = append(missing, doc)
		}
	}
	initial := runtimeState.service.Statistics()
	if len(existingIDs) > 0 {
		log.Info("Resuming semantic indexing",
			"committed_documents", len(existingIDs),
			"remaining_documents", len(missing),
			"generation", generationID(initial),
		)
	}
	if len(missing) == 0 {
		log.Info("Semantic index already covers the corpus", "documents", len(existingIDs))
		return nil
	}

	checkpointSize := len(missing)
	durable := initial.Storage != nil
	if durable {
		if runtimeState.readOnly {
			return errors.New("semantic persistence.save_on_build is false: cannot add missing documents to an opened index")
		}
		checkpointSize = runtimeState.checkpointDocs
	}

	var indexed atomic.Int64
	var embeddingDuration, commitDuration, durableCommitDuration, pruneDuration time.Duration
	for offset := 0; offset < len(missing); offset += checkpointSize {
		end := min(offset+checkpointSize, len(missing))
		embedStartedAt := time.Now()
		if err := embedSemanticBatch(
			ctx, log, runtimeState, missing[offset:end], int64(len(existingIDs)), &indexed, startedAt,
		); err != nil {
			return err
		}
		embeddingDuration += time.Since(embedStartedAt)

		commitStartedAt := time.Now()
		var checkpointCommitDuration, checkpointDurableDuration, checkpointPruneDuration time.Duration
		if err := runtimeState.service.Commit(ctx); err != nil {
			return fmt.Errorf("commit semantic checkpoint: %w", runtimeState.resolveSaveError(ctx, err))
		}
		if durable {
			checkpointDurableDuration = time.Since(commitStartedAt)
			durableCommitDuration += checkpointDurableDuration
			pruneStartedAt := time.Now()
			if _, pruneErr := semanticpersist.Prune(ctx, runtimeState.openOptions.Path, semanticpersist.PruneOptions{
				RetainGenerations: max(2, runtimeState.compaction.RetainGenerations),
				Limits:            runtimeState.openOptions.Limits,
			}); pruneErr != nil {
				log.Warn("Could not prune old semantic generations", "error", pruneErr)
			}
			checkpointPruneDuration = time.Since(pruneStartedAt)
			pruneDuration += checkpointPruneDuration
		} else {
			checkpointCommitDuration = time.Since(commitStartedAt)
			commitDuration += checkpointCommitDuration
		}

		stats := runtimeState.service.Statistics()
		log.Info("Semantic checkpoint committed",
			"documents", stats.Documents,
			"live_vectors", stats.LiveVectors,
			"hnsw_duration", checkpointCommitDuration,
			"durable_commit_and_save_duration", checkpointDurableDuration,
			"prune_duration", checkpointPruneDuration,
			"generation", generationID(stats),
		)
	}

	stats := runtimeState.service.Statistics()
	var persistedBytes int64
	if durable {
		persistedBytes, err = directorySize(runtimeState.openOptions.Path)
		if err != nil {
			return fmt.Errorf("measure semantic persistence: %w", err)
		}
	}
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	log.Info("Semantic indexing summary",
		"documents", stats.Documents,
		"vectors", stats.LiveVectors,
		"embedded_this_run", indexed.Load(),
		"embedding_duration", embeddingDuration,
		"hnsw_duration", commitDuration,
		"durable_commit_and_save_duration", durableCommitDuration,
		"prune_duration", pruneDuration,
		"total_duration", time.Since(startedAt),
		"heap_alloc_bytes", after.HeapAlloc,
		"allocated_bytes", after.TotalAlloc-before.TotalAlloc,
		"persisted_bytes", persistedBytes,
	)
	return nil
}

func embedSemanticBatch(
	ctx context.Context,
	log *slog.Logger,
	runtimeState *semanticRuntime,
	documents []models.Document,
	previouslyCommitted int64,
	indexed *atomic.Int64,
	startedAt time.Time,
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
						"elapsed", time.Since(startedAt),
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

func directorySize(root string) (int64, error) {
	var size int64
	err := filepath.WalkDir(root, func(_ string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.Type().IsRegular() {
			info, err := entry.Info()
			if err != nil {
				return err
			}
			size += info.Size()
		}
		return nil
	})
	return size, err
}
