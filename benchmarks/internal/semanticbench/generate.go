package semanticbench

import (
	"bufio"
	"compress/gzip"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf8"

	"github.com/dariasmyr/fts-engine/v2/pkg/chunk"
	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/encoding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
)

// GenerateDataset embeds source texts and publishes the dataset with its exact answers.
// newClient must resolve the model afresh on each call.
func GenerateDataset(ctx context.Context, newClient func(context.Context) (embedding.Client, error),
	wiki, queries, dir string, limit, depth int,
) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	dir = filepath.Clean(dir)
	if _, err := os.Lstat(dir); err == nil {
		return "", fmt.Errorf("%s: %w", dir, os.ErrExist)
	} else if !os.IsNotExist(err) {
		return "", err
	}
	parent := filepath.Dir(dir)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return "", err
	}
	tmp, err := os.MkdirTemp(parent, ".embedding-*")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(tmp)
	client, err := newClient(ctx)
	if err != nil {
		return "", err
	}
	model := client.Model()
	if err := encodeInputs(ctx, client, wiki, queries, tmp, limit); err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	// Comparing endpoints cannot detect a change that was reverted mid-export.
	current, err := newClient(ctx)
	if err != nil {
		return "", fmt.Errorf("recheck model after export: %w", err)
	}
	if got := current.Model(); got != model {
		return "", fmt.Errorf("model changed during export: %+v -> %+v", model, got)
	}
	hash, err := writeDatasetManifest(ctx, tmp, depth)
	if err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := os.Rename(tmp, dir); err != nil {
		return "", err
	}
	return hash, nil
}

func encodeInputs(ctx context.Context, client embedding.Client, wiki, queries, dir string, limit int) error {
	model := client.Model()
	cfg, err := service.DefaultConfig(model)
	if err != nil {
		return err
	}
	splitter, err := chunk.NewSplitter(cfg.Pipeline.Chunking)
	if err != nil {
		return err
	}
	limits := cfg.Pipeline.Limits
	input := encoding.InputLimits{
		MaxFields: limits.MaxFields, MaxSourceBytes: limits.MaxSourceBytes, MaxEmbeddingBytes: limits.MaxEmbeddingBytes,
		MaxChunks: cfg.Index.Operational.Ingestion.MaxChunksPerDocument,
	}
	query := input
	query.MaxChunks = cfg.Index.Operational.Search.MaxQueryChunks
	pipeline, err := encoding.NewPipeline(encoding.PipelineConfig{
		Client: client, Splitter: splitter, DocumentLimits: input, QueryLimits: query,
	})
	if err != nil {
		return err
	}
	texts, err := os.ReadFile(queries)
	if err != nil {
		return err
	}
	if !utf8.Valid(texts) || len(texts) == 0 {
		return fmt.Errorf("%s: expected non-empty UTF-8 queries", queries)
	}
	var lengths []int
	var values []byte
	for line := range strings.Lines(string(texts)) {
		text := strings.TrimSpace(line)
		vectors, err := pipeline.EncodeQuery(ctx, text)
		if err != nil {
			return fmt.Errorf("query line %d: %w", len(lengths)+1, err)
		}
		lengths = append(lengths, len(vectors))
		for _, v := range vectors {
			values, err = binary.Append(values, binary.LittleEndian, v)
			if err != nil {
				return err
			}
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "queries.f32le"), values, 0o644); err != nil {
		return err
	}
	hash, err := encodeWiki(ctx, pipeline, wiki, dir, limit)
	if err != nil {
		return err
	}
	source, err := json.MarshalIndent(map[string]any{
		"source": "wikipedia:abstracts:" + hash, "query_text_sha256": fmt.Sprintf("%x", sha256.Sum256(texts)),
		"model": model.ID, "revision": model.Revision, "dimensions": model.Dimensions,
		"context_tokens": model.ContextTokens, "document_prefix": model.DocumentPrefix, "query_prefix": model.QueryPrefix,
		"chunking": cfg.Pipeline.Chunking, "encoding_version": cfg.Pipeline.EncodingBehaviorVersion,
		"query_lengths": lengths,
	}, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "source.json"), source, 0o644)
}

func encodeWiki(ctx context.Context, pipeline *encoding.Pipeline, path, dir string, limit int) (string, error) {
	refs, err := os.Create(filepath.Join(dir, "chunks.jsonl"))
	if err != nil {
		return "", err
	}
	defer refs.Close()
	vectors, err := os.Create(filepath.Join(dir, "vectors.f32le"))
	if err != nil {
		return "", err
	}
	defer vectors.Close()
	encoder := json.NewEncoder(refs)
	output := bufio.NewWriterSize(vectors, 1<<20)
	source := sha256.New()
	err = visitWiki(ctx, path, limit, func(page wikiPage) error {
		doc := page.document()
		text := doc.Fields["content"].Text
		fmt.Fprintf(source, "%s:%d:%s", doc.ID, len(text), text)
		chunks, err := pipeline.EncodeDocument(ctx, doc)
		if err != nil {
			return err
		}
		for _, c := range chunks {
			if err := encoder.Encode(c.Ref); err != nil {
				return err
			}
			if err := binary.Write(output, binary.LittleEndian, c.Embedding); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	if err := output.Flush(); err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", source.Sum(nil)), nil
}

type wikiPage struct {
	ID       document.ID `xml:"-"`
	Title    string      `xml:"title"`
	URL      string      `xml:"url"`
	Abstract string      `xml:"abstract"`
}

func (p wikiPage) document() document.Document {
	text := strings.TrimSpace(strings.TrimSpace(p.Title) + "\n" + strings.TrimSpace(p.Abstract))
	return document.Document{ID: p.ID, Fields: map[string]document.FieldData{"content": {Text: text}}}
}

func visitWiki(ctx context.Context, path string, limit int, visit func(wikiPage) error) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	reader, err := gzip.NewReader(file)
	if err != nil {
		return err
	}
	defer reader.Close()
	decoder := xml.NewDecoder(reader)
	count := 0
	for limit == 0 || count < limit {
		if err := ctx.Err(); err != nil {
			return err
		}
		token, err := decoder.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		start, ok := token.(xml.StartElement)
		if !ok || start.Name.Local != "doc" {
			continue
		}
		var page wikiPage
		if err := decoder.DecodeElement(&page, &start); err != nil {
			return err
		}
		if strings.TrimSpace(page.Title) == "" && strings.TrimSpace(page.Abstract) == "" {
			continue
		}
		// Match the demo loader's document IDs, independently of the stored index.
		key := page.Title + "|" + page.URL + "|" + page.Abstract
		page.ID = document.ID(fmt.Sprintf("%x", md5.Sum([]byte(key))))
		if err := visit(page); err != nil {
			return fmt.Errorf("document %d (%s): %w", count+1, page.ID, err)
		}
		count++
		if count%1000 == 0 {
			fmt.Fprintf(os.Stderr, "processed %d documents\n", count)
		}
	}
	if count == 0 || limit > 0 && count < limit {
		return fmt.Errorf("%s: found %d non-empty documents, limit=%d", path, count, limit)
	}
	return nil
}
