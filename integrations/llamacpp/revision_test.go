package llamacpp

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestSnapshotRevision(t *testing.T) {
	const commit = "0188c9bf409793f810680a5a431e7b899c46104c"
	const dir = "models--nomic-ai--nomic-embed-text-v1.5-GGUF/snapshots/" + commit + "/"
	const prefix = "hf:nomic-ai/nomic-embed-text-v1.5-GGUF@" + commit + "/"
	for _, tt := range []struct {
		name, path, want string
	}{
		{"snapshot", "/cache/" + dir + "model.f16.gguf", prefix + "model.f16.gguf"},
		{"different file", dir + "model.q4.gguf", prefix + "model.q4.gguf"},
		{"nested", dir + "sub/model.gguf", prefix + "sub/model.gguf"},
		{"windows", `D:\hub\` + strings.ReplaceAll(dir, "/", `\`) + `sub\model.gguf`, prefix + "sub/model.gguf"},
		{"missing path", "", ""},
		{"local file", "/models/model.gguf", ""},
		{"unversioned", strings.Replace(dir, commit, "main", 1) + "model.gguf", ""},
		{"invalid commit", strings.Replace(dir, commit, strings.Repeat("x", 40), 1) + "model.gguf", ""},
		{"invalid repo", "models--missing/snapshots/" + commit + "/model.gguf", ""},
		{"missing file", dir, ""},
		{"traversal", dir + "../model.gguf", ""},
		{"split weights", dir + "model-00001-of-00002.gguf", ""},
		{"other file", dir + "config.json", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := snapshotRevision(tt.path); got != tt.want {
				t.Fatalf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestNewInfersRevision(t *testing.T) {
	const route = "org/model:F16+gpu&test"
	const commit = "0123456789abcdef0123456789abcdef01234567"
	const path = "/cache/models--org--model/snapshots/" + commit + "/model.gguf"
	const want = "hf:org/model@" + commit + "/model.gguf"
	for _, tt := range []struct {
		name, alias, path string
		cold              bool
		status            int
		wantErr           string
	}{
		{name: "direct", alias: route, path: path},
		{name: "cold router", cold: true, alias: route, path: path},
		{name: "wrong route", alias: "other", path: path, wantErr: "returned model"},
		{name: "missing alias", path: path, wantErr: "Config.Revision"},
		{name: "missing path", alias: route, wantErr: "Config.Revision"},
		{name: "local file", alias: route, path: "/private/model.gguf", wantErr: "Config.Revision"},
		{name: "props unavailable", status: 403, wantErr: "403 Forbidden"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				step := calls.Add(1)
				switch {
				case tt.cold && step == 1 && r.Method == "GET" && r.URL.Path == "/v1/models":
					w.Write([]byte(`{"data":[{"id":"` + route + `","status":{"value":"unloaded"}}]}`))
				case tt.cold && step == 2 && r.Method == "POST" && r.URL.Path == "/v1/embeddings":
					w.Write([]byte(`{"model":"` + route + `","data":[{"index":0,"embedding":[1,0]}]}`))
				case r.Method == "GET" && r.URL.Path == "/v1/models":
					status := ""
					if tt.cold {
						status = `"status":{"value":"loaded"},`
					}
					w.Write([]byte(`{"data":[{` + status + `"id":"` + route + `","meta":{"n_embd":2,"n_ctx":512}}]}`))
				case r.Method == "GET" && r.URL.Path == "/props":
					q := r.URL.Query()
					if tt.cold {
						if q.Get("model") != route || q.Get("autoload") != "false" || len(q) != 2 {
							t.Errorf("unexpected router query: %s", r.URL)
						}
					} else if r.URL.RawQuery != "" {
						t.Errorf("unexpected direct query: %s", r.URL)
					}
					if tt.status != 0 {
						w.WriteHeader(tt.status)
						return
					}
					json.NewEncoder(w).Encode(map[string]string{"model_alias": tt.alias, "model_path": tt.path})
				default:
					t.Errorf("unexpected request: %s %s", r.Method, r.URL)
					w.WriteHeader(http.StatusBadRequest)
				}
			}))
			defer server.Close()
			c, err := New(t.Context(), Config{BaseURL: server.URL, HTTPClient: server.Client(), Model: route})
			wantCalls := int32(2)
			if tt.cold {
				wantCalls = 4
			}
			if calls.Load() != wantCalls {
				t.Fatalf("got %d requests, want %d", calls.Load(), wantCalls)
			}
			if tt.wantErr != "" {
				if c != nil || err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("expected %q and nil client, got %v, %v", tt.wantErr, c, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := c.Model().Revision; got != want {
				t.Fatalf("got %q, want %q", got, want)
			}
		})
	}
}
