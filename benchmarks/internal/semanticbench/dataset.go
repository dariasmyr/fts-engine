// Package semanticbench defines the document-level inputs for semantic research.
package semanticbench

import (
	"bufio"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/dariasmyr/fts-engine/v2/pkg/chunk"
	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

type source struct {
	Source         string       `json:"source"`
	QueryHash      string       `json:"query_text_sha256"`
	Chunking       chunk.Config `json:"chunking"`
	DocumentPrefix string       `json:"document_prefix"`
	QueryPrefix    string       `json:"query_prefix"`
	Model          string       `json:"model"`
	Revision       string       `json:"revision"`
	Dimensions     int          `json:"dimensions"`
	QueryLengths   []int        `json:"query_lengths"`
}

type manifest struct {
	Version int               `json:"version"`
	SHA256  map[string]string `json:"sha256"`
	Depth   int               `json:"depth"`
	Truth   [][]document.ID   `json:"truth"`
}

// Each document is a contiguous group of chunks in source order.
type dataset struct {
	source
	Documents [][]index.ChunkEmbedding
	Queries   [][][]float32
	Truth     [][]document.ID
	Hash      string
}

// An artifact carries only the queries and the original dataset manifest.
func loadDataset(dir string, withDocuments bool) (*dataset, error) {
	data, err := os.ReadFile(filepath.Join(dir, "dataset.json"))
	if err != nil {
		return nil, err
	}
	var m manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("dataset.json: %w", err)
	}
	if m.Version != 1 || m.Depth < 1 {
		return nil, fmt.Errorf("dataset version=%d (want 1), depth=%d (min 1)", m.Version, m.Depth)
	}
	d, hashes, err := readInputs(dir, withDocuments)
	if err != nil {
		return nil, err
	}
	for name, got := range hashes {
		if got != m.SHA256[name] {
			return nil, fmt.Errorf("%s: SHA-256 %s, want %s", name, got, m.SHA256[name])
		}
	}
	if len(m.Truth) != len(d.Queries) {
		return nil, fmt.Errorf("truth has %d queries, want %d", len(m.Truth), len(d.Queries))
	}
	ids := make(map[document.ID]int, len(d.Documents))
	for _, doc := range d.Documents {
		ids[doc[0].Ref.DocID] = -1
	}
	for i, hits := range m.Truth {
		if len(hits) != m.Depth {
			return nil, fmt.Errorf("query %d: truth has %d documents, want %d", i, len(hits), m.Depth)
		}
		for _, id := range hits {
			if last, ok := ids[id]; id == "" || (!ok && withDocuments) || (ok && last == i) {
				return nil, fmt.Errorf("query %d: unknown or duplicate document %q", i, id)
			}
			ids[id] = i
		}
	}
	d.Truth = m.Truth
	d.Hash = fmt.Sprintf("%x", sha256.Sum256(data))
	return d, nil
}

func readInputs(dir string, withDocuments bool) (*dataset, map[string]string, error) {
	hashes := make(map[string]string)
	read := func(name string) ([]byte, error) {
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return nil, err
		}
		hashes[name] = fmt.Sprintf("%x", sha256.Sum256(data))
		return data, nil
	}
	data, err := read("source.json")
	if err != nil {
		return nil, nil, err
	}
	d := new(dataset)
	if err := json.Unmarshal(data, &d.source); err != nil {
		return nil, nil, fmt.Errorf("source.json: %w", err)
	}
	if d.Source == "" || d.Model == "" || d.Revision == "" || len(d.QueryLengths) == 0 {
		return nil, nil, fmt.Errorf("source.json: source, model, revision and query_lengths are required")
	}
	spec, err := vector.NewSpec(d.Dimensions)
	if err != nil {
		return nil, nil, err
	}
	queries, err := read("queries.f32le")
	if err != nil {
		return nil, nil, err
	}
	if err := d.decodeQueries(spec, queries); err != nil {
		return nil, nil, err
	}
	if withDocuments {
		if err := d.readDocuments(dir, spec, hashes); err != nil {
			return nil, nil, err
		}
	}
	return d, hashes, nil
}

func (d *dataset) decodeQueries(spec vector.Spec, queries []byte) error {
	if d.Dimensions > len(queries)/4 {
		return fmt.Errorf("queries.f32le: %d bytes cannot hold %d dimensions", len(queries), d.Dimensions)
	}
	width := 4 * d.Dimensions
	scratch := make([]float32, d.Dimensions)
	for i, count := range d.QueryLengths {
		if count < 1 || count > len(queries)/width {
			return fmt.Errorf("query %d: length=%d, remaining vectors=%d", i, count, len(queries)/width)
		}
		query := make([][]float32, count)
		for j := range query {
			query[j] = make([]float32, d.Dimensions)
			if _, err := binary.Decode(queries[:width], binary.LittleEndian, query[j]); err != nil {
				return err
			}
			queries = queries[width:]
			if _, err := spec.PrepareInto(scratch, query[j]); err != nil {
				return fmt.Errorf("query %d vector %d: %w", i, j, err)
			}
		}
		d.Queries = append(d.Queries, query)
	}
	if len(queries) != 0 {
		return fmt.Errorf("queries.f32le: %d trailing bytes", len(queries))
	}
	return nil
}

func (d *dataset) readDocuments(dir string, spec vector.Spec, hashes map[string]string) error {
	refs, err := os.Open(filepath.Join(dir, "chunks.jsonl"))
	if err != nil {
		return err
	}
	defer refs.Close()
	vectors, err := os.Open(filepath.Join(dir, "vectors.f32le"))
	if err != nil {
		return err
	}
	defer vectors.Close()
	chunkHash, vectorHash := sha256.New(), sha256.New()
	rows := bufio.NewScanner(io.TeeReader(refs, chunkHash))
	input := bufio.NewReaderSize(io.TeeReader(vectors, vectorHash), 1<<20)
	raw := make([]byte, 4*d.Dimensions)
	scratch := make([]float32, d.Dimensions)
	seen := make(map[document.ID]bool)
	chunks := make(map[index.ChunkID]bool)
	var current document.ID
	for n := 0; rows.Scan(); n++ {
		var ref index.Ref
		if err := json.Unmarshal(rows.Bytes(), &ref); err != nil {
			return fmt.Errorf("chunk %d: %w", n, err)
		}
		if err := ref.ValidateMetadata(); err != nil {
			return fmt.Errorf("chunk %d: %w", n, err)
		}
		if ref.DocID != current {
			if seen[ref.DocID] {
				return fmt.Errorf("chunk %d: non-contiguous document %q", n, ref.DocID)
			}
			current = ref.DocID
			seen[current] = true
			clear(chunks)
			d.Documents = append(d.Documents, nil)
		}
		if chunks[ref.ID] {
			return fmt.Errorf("document %q: duplicate chunk %q", current, ref.ID)
		}
		chunks[ref.ID] = true
		if _, err := io.ReadFull(input, raw); err != nil {
			return fmt.Errorf("vectors.f32le row %d: %w", n, err)
		}
		values := make([]float32, d.Dimensions)
		if _, err := binary.Decode(raw, binary.LittleEndian, values); err != nil {
			return fmt.Errorf("vectors.f32le row %d: %w", n, err)
		}
		if _, err := spec.PrepareInto(scratch, values); err != nil {
			return fmt.Errorf("chunk %d: %w", n, err)
		}
		last := len(d.Documents) - 1
		d.Documents[last] = append(d.Documents[last], index.ChunkEmbedding{Ref: ref, Embedding: values})
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("chunks.jsonl: %w", err)
	}
	if len(d.Documents) == 0 {
		return fmt.Errorf("chunks.jsonl: no documents")
	}
	if _, err := input.ReadByte(); err != io.EOF {
		if err != nil {
			return err
		}
		return fmt.Errorf("vectors.f32le: trailing bytes after last chunk")
	}
	hashes["chunks.jsonl"] = fmt.Sprintf("%x", chunkHash.Sum(nil))
	hashes["vectors.f32le"] = fmt.Sprintf("%x", vectorHash.Sum(nil))
	return nil
}
