package semanticbench

import (
	"compress/gzip"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
)

func wikiInputs(t *testing.T) (string, string) {
	t.Helper()
	dir := t.TempDir()
	wiki := filepath.Join(dir, "wiki.xml.gz")
	file, err := os.Create(wiki)
	if err != nil {
		t.Fatal(err)
	}
	gz := gzip.NewWriter(file)
	if _, err := gz.Write([]byte(`<feed><doc><title> Tree </title><abstract>Oak</abstract></doc><doc><title>Rock</title></doc></feed>`)); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	queries := filepath.Join(dir, "queries.txt")
	if err := os.WriteFile(queries, []byte("plantlife\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return wiki, queries
}

func wikiModel() embedding.Model {
	return embedding.Model{
		ID: "test", Revision: "v1", Dimensions: 2, ContextTokens: 8,
		DocumentPrefix: "doc: ", QueryPrefix: "query: ",
	}
}

func wikiEmbed(_ context.Context, texts []string) ([][]float32, error) {
	vectors := make([][]float32, len(texts))
	for i, text := range texts {
		switch text {
		case "query: plantl":
			vectors[i] = []float32{3, 4}
		case "query: life":
			vectors[i] = []float32{5, 0}
		case "doc: Tree\nOak":
			vectors[i] = []float32{7, 0}
		case "doc: Rock":
			vectors[i] = []float32{0, 9}
		}
	}
	return vectors, nil
}

func TestEncodeInputsUsesFreshModelOutputs(t *testing.T) {
	wiki, queries := wikiInputs(t)
	dir := t.TempDir()
	model := wikiModel()
	var inputs []string
	client, err := embedding.NewClient(model, func(ctx context.Context, texts []string) ([][]float32, error) {
		inputs = append(inputs, texts...)
		return wikiEmbed(ctx, texts)
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := encodeInputs(t.Context(), client, wiki, queries, dir, 1); err != nil {
		t.Fatal(err)
	}
	if want := []string{"query: plantl", "query: life", "doc: Tree\nOak"}; !reflect.DeepEqual(inputs, want) {
		t.Fatalf("embedded %q, want %q", inputs, want)
	}
	if _, err := writeDatasetManifest(t.Context(), dir, 1); err != nil {
		t.Fatal(err)
	}
	d, err := loadDataset(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	if d.Revision != model.Revision || len(d.Documents) != 1 || d.Documents[0][0].Embedding[0] != 7 ||
		!reflect.DeepEqual(d.Queries, [][][]float32{{{3, 4}, {5, 0}}}) {
		t.Fatalf("expected unnormalized model outputs: %+v", d)
	}
}

func TestGenerateDatasetMatchesFrozenExport(t *testing.T) {
	// Captured with the pre-factory CLI and a deterministic HTTP provider.
	frozen, err := loadDataset("testdata/wiki-v1", true)
	if err != nil {
		t.Fatal(err)
	}
	wiki, queries := wikiInputs(t)
	dir := filepath.Join(t.TempDir(), "dataset")
	calls := 0
	var inputs []string
	newClient := func(ctx context.Context) (embedding.Client, error) {
		calls++
		if calls == 2 && len(inputs) != 4 {
			t.Fatalf("rechecked before encoding finished: %q", inputs)
		}
		return embedding.NewClient(wikiModel(), func(ctx context.Context, texts []string) ([][]float32, error) {
			inputs = append(inputs, texts...)
			return wikiEmbed(ctx, texts)
		})
	}
	hash, err := GenerateDataset(t.Context(), newClient, wiki, queries, dir, 0, 2)
	if err != nil {
		t.Fatal(err)
	}
	got, err := loadDataset(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	if calls != 2 || hash != frozen.Hash || !reflect.DeepEqual(got, frozen) {
		t.Fatalf("client creations=%d, export=%s, want 2 and %s", calls, hash, frozen.Hash)
	}
}

func TestCompareFrozenReference(t *testing.T) {
	wiki, queries := wikiInputs(t)
	ref, err := LoadReference(t.Context(), "testdata/wiki-v1", wiki, queries)
	if err != nil {
		t.Fatal(err)
	}
	client, err := embedding.NewClient(wikiModel(), wikiEmbed)
	if err != nil {
		t.Fatal(err)
	}
	got, err := ref.Compare(t.Context(), client, 2, 1)
	if err != nil {
		t.Fatal(err)
	}
	if got.Top1Matches != 1 || got.TopKOverlap != 2 || got.MinCosine < 0.99999 || got.Documents != 2 {
		t.Fatalf("unexpected agreement: %+v", got)
	}
	if err := os.WriteFile(queries, []byte("different\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadReference(t.Context(), "testdata/wiki-v1", wiki, queries); err == nil {
		t.Fatal("accepted different query texts")
	}
}

func TestGenerateDatasetDoesNotPublishOnFailure(t *testing.T) {
	wiki, queries := wikiInputs(t)
	unavailable := errors.New("model unavailable")
	for _, tc := range []struct {
		name    string
		calls   int
		change  func(*embedding.Model)
		wantErr error
	}{
		{name: "revision changed", calls: 2, change: func(m *embedding.Model) { m.Revision = "v2" }},
		{name: "prefix changed", calls: 2, change: func(m *embedding.Model) { m.QueryPrefix = "other: " }},
		{name: "recheck failed", calls: 2, wantErr: unavailable},
		{name: "canceled during embedding", calls: 1, wantErr: context.Canceled},
		{name: "invalid gzip", calls: 1, wantErr: gzip.ErrHeader},
		{name: "existing directory", calls: 0, wantErr: os.ErrExist},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			parent := t.TempDir()
			dir := filepath.Join(parent, "dataset")
			input := wiki
			if tc.wantErr == gzip.ErrHeader {
				input = queries
			}
			if tc.wantErr == os.ErrExist {
				if err := os.Mkdir(dir, 0o700); err != nil {
					t.Fatal(err)
				}
			}
			calls := 0
			newClient := func(ctx context.Context) (embedding.Client, error) {
				calls++
				model := wikiModel()
				if calls == 2 {
					if tc.wantErr == unavailable {
						return nil, unavailable
					}
					if tc.change != nil {
						tc.change(&model)
					}
				}
				return embedding.NewClient(model, func(ctx context.Context, texts []string) ([][]float32, error) {
					if tc.wantErr == context.Canceled {
						cancel()
					}
					return wikiEmbed(ctx, texts)
				})
			}
			hash, err := GenerateDataset(ctx, newClient, input, queries, dir, 0, 2)
			if err == nil || hash != "" || calls != tc.calls || (tc.wantErr != nil && !errors.Is(err, tc.wantErr)) {
				t.Fatalf("hash=%q calls=%d err=%v, want no hash, %d calls and %v", hash, calls, err, tc.calls, tc.wantErr)
			}
			if tc.change != nil && !strings.Contains(err.Error(), "model changed") {
				t.Fatalf("unexpected error: %v", err)
			}
			if tc.wantErr == os.ErrExist {
				if err := os.Remove(dir); err != nil {
					t.Fatal(err)
				}
			}
			if files, err := os.ReadDir(parent); err != nil || len(files) != 0 {
				t.Fatalf("partial export: %v, %v", files, err)
			}
		})
	}
}
