package semanticbench

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
)

func smallDataset(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	const source = `{"source":"test","model":"axes","revision":"1","dimensions":2,"query_lengths":[1,2]}`
	const chunks = `{"DocID":"c","ID":"x","Field":"title"}
{"DocID":"a","ID":"x","Field":"body","StartByte":0,"EndByte":10}
{"DocID":"a","ID":"y","Field":"body","Ordinal":1,"StartByte":10,"EndByte":20}
{"DocID":"b","ID":"x","Field":"title"}`
	for name, text := range map[string]string{"source.json": source, "chunks.jsonl": chunks} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for name, values := range map[string][]float32{
		"vectors.f32le": {1, 0, 0, 2, 0, 3, 1, 1},
		"queries.f32le": {0, 1, 1, 0, 0, 1},
	} {
		data, err := binary.Append(nil, binary.LittleEndian, values)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func TestDocumentTruth(t *testing.T) {
	t.Parallel()
	dir := smallDataset(t)
	hash, err := writeDatasetManifest(t.Context(), dir, 2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writeDatasetManifest(t.Context(), dir, 1); !errors.Is(err, os.ErrExist) {
		t.Fatalf("replacing frozen truth: %v", err)
	}
	d, err := loadDataset(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	// Both closest rows belong to a. With two query vectors a and c tie,
	// so document ID must win over the source order.
	want := [][]document.ID{{"a", "b"}, {"a", "c"}}
	if !reflect.DeepEqual(d.Truth, want) || d.Hash != hash {
		t.Fatalf("truth=%v hash=%s, want %v %s", d.Truth, d.Hash, want, hash)
	}
	if len(d.Documents) != 3 || len(d.Documents[1]) != 2 || d.Documents[1][1].Embedding[1] != 3 ||
		d.Documents[1][1].Ref.StartByte != 10 || len(d.Queries[1]) != 2 {
		t.Fatalf("lost original values or boundaries: %+v", d)
	}
	again, err := writeDatasetManifest(t.Context(), smallDataset(t), 2)
	if err != nil || again != hash {
		t.Fatalf("repeated generation: %s, %v; want %s", again, err, hash)
	}
	if _, err := writeDatasetManifest(t.Context(), smallDataset(t), 4); err == nil {
		t.Fatal("accepted top-4 with only three documents")
	}
}

func TestDatasetRejectsChangedInputs(t *testing.T) {
	t.Parallel()
	dir := smallDataset(t)
	if _, err := writeDatasetManifest(t.Context(), dir, 2); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "vectors.f32le")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[0] ^= 1
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadDataset(dir, true); err == nil || !strings.Contains(err.Error(), "vectors.f32le: SHA-256") {
		t.Fatalf("modified vector: %v", err)
	}
}

func TestDatasetRejectsInvalidInputs(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, file, from, to, want string
	}{
		{"duplicate chunk", "chunks.jsonl", `"ID":"y"`, `"ID":"x"`, "duplicate chunk"},
		{"split document", "chunks.jsonl", `"DocID":"b"`, `"DocID":"c"`, "non-contiguous"},
		{"unused query", "source.json", "[1,2]", "[1,1]", "trailing bytes"},
		{"zero vector", "vectors.f32le", "\x80\x3f", "\x00\x00", "zero-norm"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := smallDataset(t)
			path := filepath.Join(dir, tc.file)
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			changed := strings.Replace(string(data), tc.from, tc.to, 1)
			if err := os.WriteFile(path, []byte(changed), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := writeDatasetManifest(t.Context(), dir, 2); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want %q", err, tc.want)
			}
			if _, err := os.Stat(filepath.Join(dir, "dataset.json")); !os.IsNotExist(err) {
				t.Fatalf("unexpected manifest: %v", err)
			}
		})
	}
}
