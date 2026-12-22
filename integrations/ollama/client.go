package ollama

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
)

const defaultMaxResponseBytes = 32 << 20

var ErrInvalidConfig = errors.New("embedding/ollama: invalid configuration")

var ErrModelMismatch = errors.New("embedding/ollama: model metadata mismatch")

type Config struct {
	// BaseURL defaults to http://localhost:11434.
	BaseURL string
	// Model is the Ollama model name or tag. New resolves its immutable digest.
	Model string

	// Dimensions optionally checks the native embedding size. Zero discovers it.
	Dimensions int
	// DocumentPrefix and QueryPrefix become part of the resolved model contract.
	DocumentPrefix string
	QueryPrefix    string
	// Truncate lets Ollama discard text beyond the context window. Leave it
	// false when chunking inputs so oversized chunks fail instead of silently
	// producing embeddings for only part of the referenced text.
	Truncate bool

	HTTPClient       *http.Client
	MaxResponseBytes int64
}

type Client struct {
	endpoint         string
	model            embedding.Model
	truncate         bool
	httpClient       *http.Client
	maxResponseBytes int64
}

var _ embedding.Client = (*Client)(nil)

func New(ctx context.Context, config Config) (*Client, error) {
	if ctx == nil {
		return nil, embedding.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	switch {
	case strings.TrimSpace(config.Model) == "":
		return nil, fmt.Errorf("%w: empty Model", ErrInvalidConfig)
	case config.Dimensions < 0:
		return nil, fmt.Errorf("%w: negative Dimensions=%d", ErrInvalidConfig, config.Dimensions)
	case config.MaxResponseBytes < 0 || config.MaxResponseBytes == math.MaxInt64:
		return nil, fmt.Errorf("%w: MaxResponseBytes=%d (0..%d)", ErrInvalidConfig, config.MaxResponseBytes, int64(math.MaxInt64-1))
	}
	if config.BaseURL == "" {
		config.BaseURL = "http://localhost:11434"
	}
	baseURL, err := url.Parse(config.BaseURL)
	if err != nil || (baseURL.Scheme != "http" && baseURL.Scheme != "https") || baseURL.Host == "" {
		return nil, fmt.Errorf("%w: BaseURL requires HTTP(S) and a host", ErrInvalidConfig)
	}
	if baseURL.RawQuery != "" || baseURL.Fragment != "" {
		return nil, fmt.Errorf("%w: BaseURL contains query or fragment", ErrInvalidConfig)
	}
	baseURL.Path = strings.TrimRight(baseURL.Path, "/")
	client := config.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 60 * time.Second}
	}
	maxResponseBytes := config.MaxResponseBytes
	if maxResponseBytes == 0 {
		maxResponseBytes = defaultMaxResponseBytes
	}
	result := &Client{
		endpoint: baseURL.String() + "/api/embed",
		model: embedding.Model{
			ID:             config.Model,
			Dimensions:     config.Dimensions,
			DocumentPrefix: config.DocumentPrefix,
			QueryPrefix:    config.QueryPrefix,
		},
		truncate:         config.Truncate,
		httpClient:       client,
		maxResponseBytes: maxResponseBytes,
	}
	if err := result.resolveAndValidateModel(ctx, baseURL.String()); err != nil {
		return nil, err
	}
	return result, nil
}

type APIError struct {
	StatusCode int
	Body       string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("embedding/ollama: API returned status %d: %s", e.StatusCode, e.Body)
}

// Model returns the immutable model metadata verified when the client was
// created.
func (c *Client) Model() embedding.Model { return c.model }

func (c *Client) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	if ctx == nil {
		return nil, embedding.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(texts) == 0 {
		return [][]float32{}, nil
	}
	payload, err := json.Marshal(struct {
		Model      string   `json:"model"`
		Input      []string `json:"input"`
		Truncate   bool     `json:"truncate"`
		Dimensions int      `json:"dimensions,omitempty"`
	}{Model: c.model.ID, Input: texts, Truncate: c.truncate, Dimensions: c.model.Dimensions})
	if err != nil {
		return nil, fmt.Errorf("embedding/ollama: encode request: %w", err)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(payload))
	if err != nil {
		return nil, fmt.Errorf("embedding/ollama: create request: %w", err)
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := c.httpClient.Do(request)
	if err != nil {
		return nil, fmt.Errorf("embedding/ollama: request: %w", err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, c.maxResponseBytes+1))
	if err != nil {
		return nil, fmt.Errorf("embedding/ollama: read response: %w", err)
	}
	if int64(len(body)) > c.maxResponseBytes {
		return nil, fmt.Errorf("embedding/ollama: response exceeds MaxResponseBytes=%d", c.maxResponseBytes)
	}
	if response.StatusCode != http.StatusOK {
		return nil, &APIError{StatusCode: response.StatusCode, Body: strings.TrimSpace(string(body))}
	}
	var decoded struct {
		Embeddings [][]float32 `json:"embeddings"`
	}
	if err := json.Unmarshal(body, &decoded); err != nil {
		return nil, fmt.Errorf("embedding/ollama: decode response: %w", err)
	}
	if len(decoded.Embeddings) != len(texts) {
		return nil, fmt.Errorf("%w: ollama returned %d embeddings for %d inputs", embedding.ErrInvalidResult, len(decoded.Embeddings), len(texts))
	}
	for row, vector := range decoded.Embeddings {
		if len(vector) != c.model.Dimensions {
			return nil, fmt.Errorf("%w: ollama vector %d has %d dimensions, want %d", embedding.ErrInvalidResult, row, len(vector), c.model.Dimensions)
		}
		for column, value := range vector {
			if math.IsNaN(float64(value)) || math.IsInf(float64(value), 0) {
				return nil, fmt.Errorf("%w: ollama vector %d contains non-finite value at dimension %d", embedding.ErrInvalidResult, row, column)
			}
		}
	}
	return decoded.Embeddings, nil
}

func (c *Client) resolveAndValidateModel(ctx context.Context, baseURL string) error {
	digest, err := c.resolveDigest(ctx, baseURL)
	if err != nil {
		return err
	}

	var shown showResponse
	if err := requestJSON(
		ctx,
		c.httpClient, c.maxResponseBytes, http.MethodPost,
		baseURL+"/api/show",
		map[string]string{"model": c.model.ID},
		&shown,
	); err != nil {
		return fmt.Errorf("embedding/ollama: inspect model: %w", err)
	}
	if len(shown.Capabilities) > 0 && !slices.Contains(shown.Capabilities, "embedding") {
		return fmt.Errorf("%w: model %q does not declare embedding capability", ErrModelMismatch, c.model.ID)
	}
	var architecture string
	if err := json.Unmarshal(shown.ModelInfo["general.architecture"], &architecture); err != nil || architecture == "" {
		return fmt.Errorf("%w: missing model architecture", ErrModelMismatch)
	}
	dimensions, err := modelInfoInteger(shown.ModelInfo, architecture+".embedding_length")
	if err != nil {
		return err
	}
	if c.model.Dimensions != 0 && dimensions != c.model.Dimensions {
		return fmt.Errorf("%w: dimensions %d, want %d", ErrModelMismatch, dimensions, c.model.Dimensions)
	}
	contextTokens, err := modelInfoInteger(shown.ModelInfo, architecture+".context_length")
	if err != nil {
		return err
	}
	verifiedDigest, err := c.resolveDigest(ctx, baseURL)
	if err != nil {
		return err
	}
	if verifiedDigest != digest {
		return fmt.Errorf("%w: model revision changed during initialization", ErrModelMismatch)
	}
	c.model.Revision = digest
	c.model.Dimensions = dimensions
	c.model.ContextTokens = contextTokens
	if err := c.model.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrModelMismatch, err)
	}
	return nil
}

func (c *Client) resolveDigest(ctx context.Context, baseURL string) (string, error) {
	var listed struct {
		Models []listedModel `json:"models"`
	}
	if err := requestJSON(ctx, c.httpClient, c.maxResponseBytes, http.MethodGet, baseURL+"/api/tags", nil, &listed); err != nil {
		return "", fmt.Errorf("embedding/ollama: list models: %w", err)
	}
	// Ollama normally lists an untagged name with its implicit :latest tag.
	names := []string{c.model.ID}
	if !strings.Contains(c.model.ID[strings.LastIndexByte(c.model.ID, '/')+1:], ":") {
		names = append(names, c.model.ID+":latest")
	}
	for _, name := range names {
		for _, candidate := range listed.Models {
			if candidate.Name != name && candidate.Model != name {
				continue
			}
			if candidate.Digest == "" {
				return "", fmt.Errorf("%w: model %q has no digest", ErrModelMismatch, c.model.ID)
			}
			c.model.ID = name
			return candidate.Digest, nil
		}
	}
	return "", fmt.Errorf("%w: model %q was not returned by /api/tags", ErrModelMismatch, c.model.ID)
}
