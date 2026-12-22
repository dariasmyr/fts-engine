// Package corpus publishes the demo's display data and preparation metadata.
package corpus

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/dariasmyr/fts-engine/demo/internal/domain/models"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
)

// State is published last with Ready=true. A pending state binds checkpoints
// to the same ordered corpus even before documents.jsonl exists.
type State struct {
	Version                      int
	Ready                        bool
	Documents, Lexical, Settings string
	SemanticSettings             string `json:",omitempty"`
	IndexID                      index.IndexID
	Generation                   index.Generation
}

func ReadState(path string) (State, error) {
	var s State
	b, err := os.ReadFile(path + ".state.json")
	if err != nil {
		return s, err
	}
	if err := json.Unmarshal(b, &s); err != nil {
		return s, fmt.Errorf("corrupt preparation metadata: %w", err)
	}
	if s.Version != 1 || s.Documents == "" || s.Settings == "" || s.Lexical == "" || (s.Ready && s.SemanticSettings != "" && s.Generation.ID == 0) {
		return s, errors.New("invalid or incomplete preparation metadata")
	}
	return s, nil
}

func (s State) Save(path string) error {
	return publish(path+".state.json", func(w io.Writer) error { return json.NewEncoder(w).Encode(s) })
}

func publish(path string, write func(io.Writer) error) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".prepare-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	w := bufio.NewWriter(f)
	err = write(w)
	if err == nil {
		err = w.Flush()
	}
	if err == nil {
		err = f.Sync()
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

type display struct {
	ID string `json:"id"`
	models.DocumentBase
}

func encode(ctx context.Context, w io.Writer, docs []models.Document) error {
	enc := json.NewEncoder(w)
	for _, doc := range docs {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := enc.Encode(display{doc.ID, doc.DocumentBase}); err != nil {
			return err
		}
	}
	return nil
}

func Digest(ctx context.Context, docs []models.Document) (string, error) {
	h := sha256.New()
	err := encode(ctx, h, docs)
	return fmt.Sprintf("%x", h.Sum(nil)), err
}

func Save(ctx context.Context, path string, docs []models.Document) error {
	return publish(path, func(w io.Writer) error { return encode(ctx, w, docs) })
}

func Load(ctx context.Context, path, digest string) (map[string]models.Document, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open display data (run prepare): %w", err)
	}
	defer f.Close()
	h := sha256.New()
	dec := json.NewDecoder(io.TeeReader(f, h))
	docs := make(map[string]models.Document)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var doc display
		err := dec.Decode(&doc)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("corrupt display data: %w", err)
		}
		if _, exists := docs[doc.ID]; exists || doc.ID == "" {
			return nil, errors.New("duplicate or empty display ID")
		}
		docs[doc.ID] = models.Document{ID: doc.ID, DocumentBase: doc.DocumentBase}
	}
	if len(docs) == 0 || fmt.Sprintf("%x", h.Sum(nil)) != digest {
		return nil, errors.New("display data checksum mismatch; run prepare with the original dump")
	}
	return docs, nil
}

// LexicalStamp detects accidental changes without reading the index twice.
// Only pre-stamp demo sets need the original content checksum.
func LexicalStamp(ctx context.Context, root string, legacy bool) (string, error) {
	h := sha256.New()
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if !d.Type().IsRegular() {
			return fmt.Errorf("unexpected lexical entry %s", path)
		}
		name, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		if legacy {
			f, err := os.Open(path)
			if err != nil {
				return err
			}
			defer f.Close()
			file := sha256.New()
			if _, err := io.Copy(file, f); err != nil {
				return err
			}
			fmt.Fprintf(h, "%q:%x\n", name, file.Sum(nil))
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		fmt.Fprintf(h, "%q:%d:%d\n", name, info.Size(), info.ModTime().UnixNano())
		return nil
	})
	stamp := fmt.Sprintf("%x", h.Sum(nil))
	if !legacy {
		stamp = "stat:" + stamp
	}
	return stamp, err
}
