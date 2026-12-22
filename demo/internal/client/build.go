package client

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	"github.com/dariasmyr/fts-engine/demo/internal/adapters/loader/wiki"
	"github.com/dariasmyr/fts-engine/demo/internal/config"
	"github.com/dariasmyr/fts-engine/demo/internal/corpus"
	"github.com/dariasmyr/fts-engine/demo/internal/domain/models"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
)

func validatePaths(cfg *config.Config) error {
	if !cfg.FTS.Persistence.Enabled || (cfg.Semantic.Enabled && !cfg.Semantic.Persistence.Enabled) {
		return errors.New("build requires persistence.enabled for every enabled index")
	}
	paths := []string{cfg.DocumentsPath, cfg.DocumentsPath + ".state.json", cfg.DumpPath, cfg.FTS.Persistence.Path}
	if cfg.Semantic.Enabled {
		paths = append(paths, cfg.Semantic.Persistence.Path)
	}
	for i, path := range paths {
		if path == "" {
			return errors.New("empty corpus or index path")
		}
		abs, err := filepath.Abs(path)
		if err != nil {
			return err
		}
		for _, other := range paths[:i] {
			sep := string(filepath.Separator)
			if strings.HasPrefix(abs+sep, other+sep) || strings.HasPrefix(other+sep, abs+sep) {
				return fmt.Errorf("use disjoint paths for dump, documents and indexes: %s overlaps %s", abs, other)
			}
		}
		paths[i] = abs
	}
	return nil
}

func loadSource(ctx context.Context, log *slog.Logger, cfg *config.Config) ([]models.Document, error) {
	docs, err := wiki.New(log, cfg.DumpPath, cfg.MaxDocuments).LoadDocuments(ctx)
	if err != nil {
		return nil, fmt.Errorf("load Wikipedia dump: %w", err)
	}
	seen := make(map[string]int, len(docs))
	out := docs[:0]
	for _, doc := range docs {
		if strings.TrimSpace(doc.Title) == "" && strings.TrimSpace(doc.Abstract) == "" {
			continue
		}
		if pos, ok := seen[doc.ID]; ok {
			if out[pos] != doc {
				return nil, fmt.Errorf("conflicting source document ID %s", doc.ID)
			}
			continue
		}
		seen[doc.ID] = len(out)
		out = append(out, doc)
	}
	if len(out) == 0 {
		return nil, errors.New("empty corpus: no documents with a title or abstract")
	}
	return out, nil
}

func Build(ctx context.Context, log *slog.Logger, cfg *config.Config) error {
	if err := validatePaths(cfg); err != nil {
		return err
	}
	docs, err := loadSource(ctx, log, cfg)
	if err != nil {
		return err
	}
	path := cfg.DocumentsPath
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}
	unlock, err := lockPreparation(dir)
	if err != nil {
		return err
	}
	defer unlock()
	digest, err := corpus.Digest(ctx, docs)
	if err != nil {
		return err
	}
	state, err := corpus.ReadState(path)
	fresh := errors.Is(err, os.ErrNotExist)
	if err != nil && !fresh {
		return err
	}
	buildLexical := fresh
	if fresh {
		if _, err := os.Lstat(path); !os.IsNotExist(err) {
			return fmt.Errorf("unmanaged display file %s; choose a fresh documents_path", path)
		}
		_, err := os.Lstat(cfg.FTS.Persistence.Path)
		if err != nil && !os.IsNotExist(err) {
			return err
		}
		if err == nil {
			return errors.New("existing lexical files without preparation metadata; choose a fresh data_dir or see demo/README.md for migration")
		}
		state = corpus.State{Version: 1, Documents: digest}
		state.Settings, err = lexicalSettings(cfg.FTS)
		if err != nil {
			return err
		}
	} else {
		if state.Documents != digest || (state.SemanticSettings != "") != cfg.Semantic.Enabled {
			return errors.New("corpus or enabled indexes changed; run build with a fresh data_dir")
		}
		_, statErr := os.Lstat(cfg.FTS.Persistence.Path)
		buildLexical = !state.Ready && os.IsNotExist(statErr)
		if buildLexical {
			settings, err := lexicalSettings(cfg.FTS)
			if err != nil || settings != state.Settings {
				return errors.New("cannot resume with different lexical settings")
			}
		} else if err := checkLexical(ctx, cfg, state); err != nil {
			return err
		}
	}
	if buildLexical && !cfg.FTS.Persistence.SaveOnBuild {
		return errors.New("set fts.persistence.save_on_build=true for a new index")
	}
	var runtime *semanticRuntime
	if cfg.Semantic.Enabled {
		runtime, err = prepareSemantic(ctx, log, cfg.Semantic, docs, &state, fresh)
		if err != nil {
			return err
		}
	}
	if buildLexical {
		if err := prepareLexical(ctx, log, *cfg, docs, &state); err != nil {
			return fmt.Errorf("build lexical index: %w", err)
		}
	} else if state.Ready {
		state.Ready = false
		if err := state.Save(path); err != nil {
			return err
		}
	}
	if runtime != nil {
		if err := populateSemanticDocuments(ctx, log, runtime, docs); err != nil {
			return err
		}
		if _, err := runSemanticCompaction(ctx, log, runtime); err != nil {
			return err
		}
		stats := runtime.service.Statistics()
		if stats.Documents != len(docs) || stats.Pending {
			return errors.New("semantic checkpoint does not cover the corpus")
		}
		state.Generation = stats.Storage.Generation
	}
	if err := corpus.Save(ctx, path, docs); err != nil {
		return fmt.Errorf("publish display documents: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	state.Ready = true
	if err := state.Save(path); err != nil {
		return fmt.Errorf("publish ready state: %w", err)
	}
	log.Info("Corpus ready", "documents", len(docs), "generation", state.Generation.ID, "display", path)
	return nil
}

func prepareLexical(ctx context.Context, log *slog.Logger, cfg config.Config, docs []models.Document, state *corpus.State) error {
	target := filepath.Clean(cfg.FTS.Persistence.Path)
	parent := filepath.Dir(target)
	if err := os.MkdirAll(parent, 0755); err != nil {
		return err
	}
	stage, err := os.MkdirTemp(parent, ".lexical-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	cfg.FTS.Persistence.Path = stage
	svc, registry, err := lexical(log, cfg, false)
	if err != nil {
		return err
	}
	for _, doc := range docs {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := indexDocument(ctx, svc, doc); err != nil {
			return fmt.Errorf("index %s: %w", doc.ID, err)
		}
	}
	if err := buildFilterIfNeeded(log, svc); err != nil {
		return err
	}
	if err := savePersistenceIfEnabled(ctx, log, &cfg, svc, registry); err != nil {
		return err
	}
	state.Lexical, err = corpus.LexicalStamp(ctx, stage, false)
	if err != nil {
		return err
	}
	// If interrupted before rename, the next build can rebuild the missing
	// lexical directory. No semantic documents have been added at this point.
	if err := state.Save(cfg.DocumentsPath); err != nil {
		return err
	}
	return os.Rename(stage, target)
}

func prepareSemantic(ctx context.Context, log *slog.Logger, cfg config.SemanticConfig, docs []models.Document, state *corpus.State, fresh bool) (*semanticRuntime, error) {
	settings, err := semanticSettings(cfg)
	if err != nil {
		return nil, err
	}
	if !fresh && settings != state.SemanticSettings {
		return nil, errors.New("semantic build settings changed; run build with a new data_dir")
	}
	state.SemanticSettings = settings
	provider, err := connect(ctx, cfg)
	if err != nil {
		return nil, err
	}
	p := cfg.Persistence
	_, err = os.Stat(filepath.Join(p.Path, "CURRENT"))
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	if err != nil && (!fresh || !p.SaveOnBuild) {
		return nil, fmt.Errorf("missing semantic CURRENT; use a fresh set with save_on_build=true: %w", err)
	}
	cfg.Persistence.LoadOnStart = true
	r, err := newSemanticRuntime(ctx, log, cfg, provider)
	if err != nil {
		return nil, err
	}
	info, err := index.Inspect(ctx, p.Path, r.openOptions.Limits)
	if err != nil {
		return nil, err
	}
	if info.Generation != r.service.Statistics().Storage.Generation ||
		(!fresh && info.IndexID != state.IndexID) || (state.Ready && info.Generation != state.Generation) {
		return nil, errors.New("unexpected semantic index or generation; verify paths before preparing")
	}
	build := info.IndexConfig.Build
	if cfg.Chunking != nil && info.Pipeline.Chunking != cfg.Chunking.Config() {
		return nil, errors.New("semantic.chunking differs from the stored pipeline; run build with a new data_dir")
	}
	if build.MaxNeighbors != cfg.Build.MaxNeighbors || build.EfConstruction != cfg.Build.EfConstruction ||
		info.IndexConfig.Operational.Capacity.MaxLiveVectors != cfg.MaxLiveVectors {
		return nil, errors.New("incompatible semantic build parameters; use original settings or a new store")
	}
	state.IndexID = info.IndexID
	if fresh && r.loadedFromDisk && r.service.Statistics().Documents > 0 {
		// With no previous preparation metadata a strict subset could be an
		// unrelated corpus. Verify full ID equality before adopting a legacy store.
		r.readOnly = true
		if err := populateSemanticDocuments(ctx, log, r, docs); err != nil {
			return nil, fmt.Errorf("legacy semantic IDs do not match; use the original dump or a fresh semantic path: %w", err)
		}
		r.readOnly = !p.SaveOnBuild
	}
	return r, nil
}
