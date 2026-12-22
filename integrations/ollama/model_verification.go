package ollama

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
)

type listedModel struct {
	Name   string `json:"name"`
	Model  string `json:"model"`
	Digest string `json:"digest"`
}

type showResponse struct {
	Capabilities []string                   `json:"capabilities"`
	ModelInfo    map[string]json.RawMessage `json:"model_info"`
}

func modelInfoInteger(info map[string]json.RawMessage, key string) (int, error) {
	raw, ok := info[key]
	if !ok {
		return 0, fmt.Errorf("%w: missing %s", ErrModelMismatch, key)
	}
	var value int
	if err := json.Unmarshal(raw, &value); err != nil || value <= 0 {
		return 0, fmt.Errorf("%w: %s must be a positive integer", ErrModelMismatch, key)
	}
	return value, nil
}

func requestJSON(ctx context.Context, client *http.Client, maxResponseBytes int64, method, endpoint string, input, output any) error {
	var body io.Reader
	if input != nil {
		data, err := json.Marshal(input)
		if err != nil {
			return err
		}
		body = bytes.NewReader(data)
	}
	request, err := http.NewRequestWithContext(ctx, method, endpoint, body)
	if err != nil {
		return err
	}
	if input != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	data, err := io.ReadAll(io.LimitReader(response.Body, maxResponseBytes+1))
	if err != nil {
		return err
	}
	if int64(len(data)) > maxResponseBytes {
		return fmt.Errorf("response exceeds MaxResponseBytes=%d", maxResponseBytes)
	}
	if response.StatusCode != http.StatusOK {
		return &APIError{StatusCode: response.StatusCode, Body: strings.TrimSpace(string(data))}
	}
	if err := json.Unmarshal(data, output); err != nil {
		return err
	}
	return nil
}
