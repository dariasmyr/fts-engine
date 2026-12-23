package llamacpp

import (
	"context"
	"fmt"
	"strings"

	"github.com/tryemys/emys/v2/pkg/embedding"
)

type modelInfo struct {
	ID     string
	Status *struct{ Value string }
	Meta   struct {
		Dimensions *int `json:"n_embd"`
		Context    *int `json:"n_ctx"`
	}
	isRouter bool
}

func (c *client) lookup(ctx context.Context, name string) (modelInfo, error) {
	var models struct{ Data []modelInfo }
	if err := c.request(ctx, "/v1/models", nil, &models); err != nil {
		return modelInfo{}, err
	}
	info, err := selectModel(models.Data, name)
	if err != nil {
		return modelInfo{}, err
	}
	info.isRouter = len(models.Data) > 1 || info.Status != nil
	if d := info.Meta.Dimensions; d != nil && *d <= 0 {
		return modelInfo{}, fmt.Errorf("llama.cpp: invalid dimensions %d", *d)
	}
	if n := info.Meta.Context; n != nil && *n < 0 {
		return modelInfo{}, fmt.Errorf("llama.cpp: invalid context_tokens %d", *n)
	}
	return info, nil
}

func (m modelInfo) needsProbe() bool {
	if m.Status != nil && m.Status.Value != "loaded" {
		return true
	}
	return m.Meta.Dimensions == nil || (m.isRouter && m.Meta.Context == nil)
}

func (c *client) resolveModel(ctx context.Context, cfg Config) (embedding.Model, error) {
	info, err := c.lookup(ctx, cfg.Model)
	if err != nil {
		return embedding.Model{}, err
	}
	c.alias = info.ID
	// Direct servers may omit n_ctx. Zero remains part of their identity.
	if info.needsProbe() {
		info, err = c.probe(ctx)
		if err != nil {
			return embedding.Model{}, err
		}
	}
	model := embedding.Model{
		ID:             "llama.cpp/" + info.ID,
		Revision:       cfg.Revision,
		Dimensions:     *info.Meta.Dimensions,
		DocumentPrefix: cfg.DocumentPrefix,
		QueryPrefix:    cfg.QueryPrefix,
	}
	if info.Meta.Context != nil {
		model.ContextTokens = *info.Meta.Context
	}
	if info.isRouter && model.ContextTokens == 0 {
		return embedding.Model{}, fmt.Errorf("llama.cpp: unknown router slot context_tokens for %q", info.ID)
	}
	if cfg.ContextTokens != 0 && cfg.ContextTokens != model.ContextTokens {
		return embedding.Model{}, fmt.Errorf("llama.cpp: context_tokens per sequence %d, want %d", model.ContextTokens, cfg.ContextTokens)
	}
	if cfg.Dimensions != 0 && cfg.Dimensions != model.Dimensions {
		return embedding.Model{}, fmt.Errorf("llama.cpp: dimensions %d, want %d", model.Dimensions, cfg.Dimensions)
	}
	if model.Revision == "" {
		model.Revision, err = c.resolveRevision(ctx, info.isRouter)
		if err != nil {
			return embedding.Model{}, err
		}
	}
	return model, nil
}

func (c *client) probe(ctx context.Context) (modelInfo, error) {
	rows, err := c.embed(ctx, []string{"."})
	if err != nil {
		return modelInfo{}, fmt.Errorf("llama.cpp: probing %q: %w", c.alias, err)
	}
	width := len(rows[0])
	if width == 0 {
		return modelInfo{}, fmt.Errorf("%w: empty llama.cpp probe embedding", embedding.ErrInvalidResult)
	}
	after, err := c.lookup(ctx, c.alias)
	if err != nil {
		return modelInfo{}, fmt.Errorf("llama.cpp: checking model after probe: %w", err)
	}
	if after.needsProbe() || after.Meta.Context == nil || *after.Meta.Context == 0 {
		return modelInfo{}, fmt.Errorf("llama.cpp: incomplete runtime metadata for %q after probe", after.ID)
	}
	if width != *after.Meta.Dimensions {
		return modelInfo{}, fmt.Errorf("%w: llama.cpp probe dimensions %d, metadata %d",
			embedding.ErrInvalidResult, width, *after.Meta.Dimensions)
	}
	return after, nil
}

func selectModel(models []modelInfo, name string) (modelInfo, error) {
	if len(models) == 0 {
		return modelInfo{}, fmt.Errorf("llama.cpp: no models available")
	}
	if len(models) > 1 && strings.TrimSpace(name) == "" {
		return modelInfo{}, fmt.Errorf("llama.cpp: multiple models available, configure Model")
	}

	var selected *modelInfo
	for i := range models {
		if name != "" && name != models[i].ID {
			continue
		}
		if selected != nil {
			return modelInfo{}, fmt.Errorf("llama.cpp: ambiguous model %q", name)
		}
		selected = &models[i]
	}
	if selected == nil {
		available := make([]string, len(models))
		for i, info := range models {
			available[i] = info.ID
		}
		return modelInfo{}, fmt.Errorf("llama.cpp: model %q not found; available: %q", name, available)
	}
	if strings.TrimSpace(selected.ID) == "" {
		return modelInfo{}, fmt.Errorf("llama.cpp: empty model name")
	}
	return *selected, nil
}
