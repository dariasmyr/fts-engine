// Package llamacpp connects the semantic engine to a single-model llama-server.
package llamacpp

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
)

const DefaultURL = "http://127.0.0.1:8080"

// Config selects a single-model llama-server. Model (alias without its digest),
// Dimensions and ContextTokens optionally check the server's active settings.
// Revision is required for aliases without a digest.
type Config struct {
	BaseURL        string
	Model          string
	Revision       string
	Dimensions     int
	ContextTokens  int
	DocumentPrefix string
	QueryPrefix    string
	HTTPClient     *http.Client
}

// New discovers the model and slot context from llama-server's /v1/models.
func New(ctx context.Context, cfg Config) (embedding.Client, error) {
	if ctx == nil {
		return nil, embedding.ErrNilContext
	}
	if cfg.BaseURL == "" {
		cfg.BaseURL = DefaultURL
	}
	u, err := url.Parse(cfg.BaseURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("llama.cpp: expected HTTP(S) base URL")
	}
	c := &client{base: strings.TrimRight(cfg.BaseURL, "/"), http: cfg.HTTPClient}
	if c.http == nil {
		c.http = &http.Client{Timeout: 90 * time.Second}
	}
	var models struct {
		Data []struct {
			ID   string
			Meta struct {
				Dimensions int `json:"n_embd"`
				Context    int `json:"n_ctx"`
			}
		}
	}
	if err := c.request(ctx, "/v1/models", nil, &models); err != nil {
		return nil, err
	}
	if len(models.Data) != 1 {
		return nil, fmt.Errorf("llama.cpp: expected one model, got %d", len(models.Data))
	}
	info := models.Data[0]
	c.alias = info.ID
	name, revision := info.ID, cfg.Revision
	if i := strings.LastIndexByte(name, '-'); i > 0 && len(name[i+1:]) == 64 {
		if _, err := hex.DecodeString(name[i+1:]); err == nil {
			digest := "sha256:" + name[i+1:]
			if revision != "" && revision != digest {
				return nil, fmt.Errorf("llama.cpp: model digest differs from configured revision")
			}
			name, revision = name[:i], digest
		}
	}
	if strings.TrimSpace(name) == "" || strings.TrimSpace(revision) == "" {
		return nil, fmt.Errorf("llama.cpp: configure a revision or serve with --alias <name>-<GGUF SHA-256>")
	}
	if cfg.Model != "" && cfg.Model != name {
		return nil, fmt.Errorf("llama.cpp: serving model %q, want %q", name, cfg.Model)
	}
	if cfg.ContextTokens != 0 && cfg.ContextTokens != info.Meta.Context {
		return nil, fmt.Errorf("llama.cpp: context_tokens per sequence %d, want %d", info.Meta.Context, cfg.ContextTokens)
	}
	if cfg.Dimensions != 0 && cfg.Dimensions != info.Meta.Dimensions {
		return nil, fmt.Errorf("llama.cpp: dimensions %d, want %d", info.Meta.Dimensions, cfg.Dimensions)
	}
	model := embedding.Model{
		ID: "llama.cpp/" + name, Revision: revision,
		Dimensions: info.Meta.Dimensions, ContextTokens: info.Meta.Context,
		DocumentPrefix: cfg.DocumentPrefix, QueryPrefix: cfg.QueryPrefix,
	}
	return embedding.NewClient(model, c.embed)
}

type client struct {
	base, alias string
	http        *http.Client
}

func (c *client) request(ctx context.Context, path string, body []byte, result any) error {
	method := http.MethodGet
	if body != nil {
		method = http.MethodPost
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("llama.cpp %s: %w", path, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		message, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("llama.cpp %s: %s: %s", path, resp.Status, message)
	}
	const limit = 32 << 20
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return err
	}
	if len(data) > limit {
		return fmt.Errorf("llama.cpp %s: response exceeds %d bytes", path, limit)
	}
	return json.Unmarshal(data, result)
}

func (c *client) embed(ctx context.Context, texts []string) ([][]float32, error) {
	if len(texts) == 0 {
		return [][]float32{}, nil
	}
	payload, err := json.Marshal(struct {
		Model  string   `json:"model"`
		Input  []string `json:"input"`
		Format string   `json:"encoding_format"`
	}{c.alias, texts, "float"})
	if err != nil {
		return nil, err
	}
	var response struct {
		Model string
		Data  []struct {
			Index     *int
			Embedding []float32
		}
	}
	if err := c.request(ctx, "/v1/embeddings", payload, &response); err != nil {
		return nil, err
	}
	if response.Model != c.alias || len(response.Data) != len(texts) {
		return nil, fmt.Errorf("%w: llama.cpp returned model %q and %d rows for %d texts", embedding.ErrInvalidResult, response.Model, len(response.Data), len(texts))
	}
	rows := make([][]float32, len(texts))
	for _, row := range response.Data {
		i := row.Index
		if i == nil || *i < 0 || *i >= len(rows) || rows[*i] != nil || row.Embedding == nil {
			return nil, fmt.Errorf("%w: invalid or duplicate llama.cpp row", embedding.ErrInvalidResult)
		}
		rows[*i] = row.Embedding
	}
	return rows, nil
}
