// Package llamacpp connects the semantic engine to llama-server.
package llamacpp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/tryemys/emys/v2/pkg/embedding"
)

const DefaultURL = "http://127.0.0.1:8080"

// Config selects one llama-server model. Model is the exact route ID and is
// required when the server lists multiple models. Dimensions and ContextTokens
// optionally check the server's active settings.
type Config struct {
	BaseURL string
	Model   string
	// Revision overrides automatic Hugging Face snapshot detection via /props.
	// Set it for other sources or to version changes to pooling or tokenization.
	Revision       string
	Dimensions     int
	ContextTokens  int
	DocumentPrefix string
	QueryPrefix    string
	HTTPClient     *http.Client
}

// New discovers the model and slot context from llama-server's /v1/models.
// For incomplete router metadata it may embed "." once, loading the selected
// model and potentially evicting another model.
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
	if cfg.Revision != "" && strings.TrimSpace(cfg.Revision) == "" {
		return nil, fmt.Errorf("llama.cpp: model revision cannot be whitespace")
	}
	c := &client{base: strings.TrimRight(cfg.BaseURL, "/"), http: cfg.HTTPClient}
	if c.http == nil {
		c.http = &http.Client{Timeout: 90 * time.Second}
	}
	model, err := c.resolveModel(ctx, cfg)
	if err != nil {
		return nil, err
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
		message, err := io.ReadAll(io.LimitReader(resp.Body, 1024))
		if err != nil {
			return fmt.Errorf("llama.cpp %s: %s: %w", path, resp.Status, err)
		}
		if resp.StatusCode == http.StatusBadRequest && bytes.Contains(message, []byte("model is not loaded")) {
			return fmt.Errorf("llama.cpp %s: %s: model is not loaded; warm it up on the server", path, resp.Status)
		}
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
	if err := json.Unmarshal(data, result); err != nil {
		return fmt.Errorf("llama.cpp %s: invalid JSON response: %w", path, err)
	}
	return nil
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
