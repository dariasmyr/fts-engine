package llamacpp

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tryemys/emys/v2/pkg/embedding"
)

func routerFixture(t *testing.T, name string) string {
	t.Helper()
	data, err := os.ReadFile("testdata/router/" + name + ".json")
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestNewResolvesModel(t *testing.T) {
	cold := routerFixture(t, "cold")
	warm := routerFixture(t, "after-bge")
	evicted := routerFixture(t, "after-nomic")
	replaceID := func(body string) string { return strings.ReplaceAll(body, "bge-m3", "other") }
	probe := `{"model":"bge-m3","data":[{"index":0,"embedding":[1` + strings.Repeat(",0", 1023) + `]}]}`
	legacy := `{"data":[{"id":"bge-m3","meta":{"n_embd":1024}}]}`
	tests := []struct {
		name               string
		first, post, last  string
		postStatus         int
		limit, wantContext int
		wantErr            string
	}{
		{name: "warm", first: warm, wantContext: 2048},
		{name: "legacy unknown", first: legacy},
		{name: "legacy explicit unknown", first: legacy, limit: 2048, wantErr: "context_tokens"},
		{name: "cold", first: cold, post: probe, last: warm, wantContext: 2048},
		{name: "evicted", first: evicted, post: probe, last: warm, limit: 2048, wantContext: 2048},
		{name: "partial", first: strings.Replace(warm, `"n_ctx": 2048,`, "", 1),
			post: probe, last: warm, wantContext: 2048},
		{name: "zero width", first: strings.Replace(warm, "1024", "0", 1), wantErr: "invalid dimensions"},
		{name: "zero slot", first: strings.Replace(warm, `"n_ctx": 2048`, `"n_ctx": 0`, 1), wantErr: "context_tokens"},
		{name: "wrong limit", first: cold, post: probe, last: warm, limit: 8192, wantErr: "context_tokens"},
		{name: "still cold", first: cold, post: probe, last: evicted, limit: 2048, wantErr: "incomplete runtime"},
		{name: "missing slot", first: cold, post: probe, last: legacy, wantErr: "incomplete runtime"},
		{name: "changed route", first: cold, post: probe, last: replaceID(warm), wantErr: "not found"},
		{name: "disappeared", first: cold, post: probe, last: `{"data":[]}`, wantErr: "no models"},
		{name: "wrong width", first: cold, post: probe, last: strings.Replace(warm, "1024", "768", 1),
			wantErr: "probe dimensions"},
		{name: "wrong response model", first: cold, post: replaceID(probe), wantErr: "returned model"},
		{name: "empty vector", first: cold, post: `{"model":"bge-m3","data":[{"index":0,"embedding":[]}]}`,
			wantErr: "empty"},
		{name: "bad format", first: cold, post: `{"data":false}`, wantErr: "invalid JSON response"},
		{name: "access denied", first: cold, post: "denied", postStatus: 403, wantErr: "403 Forbidden"},
		{name: "manual warmup", first: cold, post: routerFixture(t, "autoload-disabled"),
			postStatus: 400, wantErr: "warm it up"},
		{name: "bad weights", first: cold, post: routerFixture(t, "load-failed"),
			postStatus: 500, wantErr: "failed to load"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				step := calls.Add(1)
				switch {
				case step == 1 && r.Method == "GET" && r.URL.RequestURI() == "/v1/models":
					w.Write([]byte(tt.first))
				case step == 2 && tt.post != "" && r.Method == "POST" && r.URL.RequestURI() == "/v1/embeddings":
					var body struct {
						Model  string
						Input  []string
						Format string `json:"encoding_format"`
					}
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
						t.Error(err)
					}
					if body.Model != "bge-m3" || body.Format != "float" || !slices.Equal(body.Input, []string{"."}) {
						t.Errorf("unexpected probe: %+v", body)
					}
					if tt.postStatus != 0 {
						w.WriteHeader(tt.postStatus)
					}
					w.Write([]byte(tt.post))
				case step == 3 && tt.last != "" && r.Method == "GET" && r.URL.RequestURI() == "/v1/models":
					w.Write([]byte(tt.last))
				default:
					t.Errorf("unexpected request %d: %s %s", step, r.Method, r.URL)
					w.WriteHeader(http.StatusBadRequest)
				}
			}))
			defer server.Close()
			cfg := Config{
				BaseURL: server.URL, HTTPClient: server.Client(), Model: "bge-m3", Revision: "release-1",
				ContextTokens: tt.limit, Dimensions: 1024, QueryPrefix: "query: ", DocumentPrefix: "doc: ",
			}
			c, err := New(t.Context(), cfg)
			wantCalls := int32(1)
			if tt.post != "" {
				wantCalls++
			}
			if tt.last != "" {
				wantCalls++
			}
			if calls.Load() != wantCalls {
				t.Fatalf("got %d requests, want %d", calls.Load(), wantCalls)
			}
			if tt.wantErr != "" {
				if c != nil || err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("want %q and nil client, got %v, %v", tt.wantErr, c, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			want := embedding.Model{
				ID: "llama.cpp/bge-m3", Revision: cfg.Revision, Dimensions: 1024, ContextTokens: tt.wantContext,
				DocumentPrefix: cfg.DocumentPrefix, QueryPrefix: cfg.QueryPrefix,
			}
			if c.Model() != want {
				t.Fatalf("got %+v, want %+v", c.Model(), want)
			}
		})
	}
}

func TestNewCanceledProbe(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cold := routerFixture(t, "cold")
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch calls.Add(1) {
		case 1:
			w.Write([]byte(cold))
		case 2:
			io.Copy(io.Discard, r.Body)
			cancel()
			select {
			case <-r.Context().Done():
			case <-time.After(3 * time.Second):
				t.Error("probe request was not canceled")
			}
		default:
			t.Errorf("unexpected request after cancellation: %s", r.URL)
		}
	}))
	defer server.Close()
	c, err := New(ctx, Config{BaseURL: server.URL, Model: "bge-m3", Revision: "v1"})
	if c != nil || !errors.Is(err, context.Canceled) || calls.Load() != 2 {
		t.Fatalf("got %v, %v after %d requests", c, err, calls.Load())
	}
}

func TestSelectModel(t *testing.T) {
	const a = "bge-m3"
	tests := []struct {
		name    string
		ids     []string
		model   string
		wantID  string
		wantErr string
	}{
		{name: "empty list", wantErr: "no models"},
		{name: "empty id", ids: []string{""}, wantErr: "empty model name"},
		{name: "blank id", ids: []string{" "}, wantErr: "empty model name"},
		{name: "single default", ids: []string{a}, wantID: a},
		{name: "missing name", ids: []string{a, "nomic"}, wantErr: "configure Model"},
		{name: "exact name only", ids: []string{a, "nomic"}, model: "bge", wantErr: `available: ["bge-m3" "nomic"]`},
		{name: "single mismatch", ids: []string{"nomic"}, model: "other", wantErr: `available: ["nomic"]`},
		{name: "first", ids: []string{a, "nomic"}, model: "bge-m3", wantID: a},
		{name: "last", ids: []string{"nomic", a}, model: "bge-m3", wantID: a},
		{name: "duplicate", ids: []string{a, a}, model: a, wantErr: "ambiguous"},
		{name: "similar routes", ids: []string{a + "-v2", a}, model: a, wantID: a},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			models := make([]modelInfo, len(tt.ids))
			for i, id := range tt.ids {
				models[i].ID = id
			}
			got, err := selectModel(models, tt.model)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("got %v, want error containing %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got.ID != tt.wantID {
				t.Fatalf("unexpected selection: %+v", got)
			}
		})
	}
}
