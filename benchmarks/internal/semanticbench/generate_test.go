package semanticbench

import (
	"compress/gzip"
	"context"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
)

func TestEncodeInputsUsesFreshModelOutputs(t *testing.T) {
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
	if err := os.WriteFile(queries, []byte("plant\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	model := embedding.Model{
		ID: "test", Revision: "v1", Dimensions: 2, ContextTokens: 512,
		DocumentPrefix: "doc: ", QueryPrefix: "query: ",
	}
	var inputs []string
	client, err := embedding.NewClient(model, func(_ context.Context, texts []string) ([][]float32, error) {
		inputs = append(inputs, texts...)
		return [][]float32{{3, 4}}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := encodeInputs(t.Context(), client, wiki, queries, dir, 1); err != nil {
		t.Fatal(err)
	}
	if want := []string{"query: plant", "doc: Tree\nOak"}; !reflect.DeepEqual(inputs, want) {
		t.Fatalf("embedded %q, want %q", inputs, want)
	}
	if _, err := writeDatasetManifest(t.Context(), dir, 1); err != nil {
		t.Fatal(err)
	}
	d, err := loadDataset(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	if d.Revision != model.Revision || d.Documents[0][0].Embedding[0] != 3 || d.Queries[0][0][1] != 4 {
		t.Fatalf("expected unnormalized model outputs: %+v", d)
	}
}
