package semanticbench

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

// BuildOptions controls only construction, never the runtime representation.
type BuildOptions struct {
	Segments       int
	Representation string
	Graph          hnsw.BuildConfig
}

func defaultBuildOptions() BuildOptions {
	return BuildOptions{
		Segments: 1, Representation: "float32",
		Graph: hnsw.BuildConfig{MaxNeighbors: 16, EfConstruction: 128},
	}
}

// BuildFlags binds the shared construction options to fs.
func BuildFlags(fs *flag.FlagSet) *BuildOptions {
	opts := defaultBuildOptions()
	fs.IntVar(&opts.Segments, "segments", opts.Segments, "number of non-empty document batches")
	fs.StringVar(&opts.Representation, "build-repr", opts.Representation, "graph construction: float32 or int8")
	fs.IntVar(&opts.Graph.MaxNeighbors, "m", opts.Graph.MaxNeighbors, "HNSW maximum neighbors")
	fs.IntVar(&opts.Graph.EfConstruction, "ef-construction", opts.Graph.EfConstruction, "HNSW construction beam width")
	fs.Uint64Var(&opts.Graph.Seed, "seed", opts.Graph.Seed, "HNSW seed")
	return &opts
}

func representation(name string) (vector.Representation, error) {
	switch name {
	case "float32":
		return vector.Float32, nil
	case "int8":
		return vector.Int8, nil
	default:
		return 0, fmt.Errorf("representation %q: expected float32 or int8", name)
	}
}

type artifact struct {
	Version       int               `json:"version"`
	DatasetHash   string            `json:"dataset_sha256"`
	StoreHashes   map[string]string `json:"store_sha256"`
	Config        index.Config      `json:"build_config"`
	BatchSizes    []int             `json:"documents_per_commit"`
	Stats         index.Statistics  `json:"statistics"`
	Generation    uint64            `json:"generation"`
	ManifestHash  string            `json:"manifest_sha256"`
	GoVersion     string            `json:"go_version"`
	GOOS          string            `json:"goos"`
	GOARCH        string            `json:"goarch"`
	BuildSettings map[string]string `json:"build_settings"`
}

var storeLimits = index.Limits{MaxFileBytes: 1 << 30, MaxLoadBytes: 8 << 30}

func storeHashes(ctx context.Context, root string) (map[string]string, error) {
	files := os.DirFS(root)
	hashes := make(map[string]string)
	err := fs.WalkDir(files, ".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() || path == "LOCK" {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if !entry.Type().IsRegular() {
			return fmt.Errorf("%s: expected regular store file", path)
		}
		f, err := files.Open(path)
		if err != nil {
			return err
		}
		defer f.Close()
		h := sha256.New()
		if _, err := io.Copy(h, f); err != nil {
			return err
		}
		hashes[path] = fmt.Sprintf("%x", h.Sum(nil))
		return nil
	})
	return hashes, err
}

// Prepare publishes a standalone artifact only after reopening the new store.
func Prepare(ctx context.Context, dataset, out string, opts BuildOptions) error {
	out = filepath.Clean(out)
	if _, err := os.Lstat(out); err == nil {
		return fmt.Errorf("%s: %w", out, os.ErrExist)
	} else if !os.IsNotExist(err) {
		return err
	}
	parent := filepath.Dir(out)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return err
	}
	tmp, err := os.MkdirTemp(parent, ".semantic-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	if err := buildArtifact(ctx, dataset, tmp, opts); err != nil {
		return err
	}
	if _, err := openArtifact(ctx, tmp, "", false); err != nil {
		return fmt.Errorf("verify artifact: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return os.Rename(tmp, out)
}

func batchSize(docs, segments, i int) int {
	size := docs / segments
	if i < docs%segments {
		size++
	}
	return size
}

func buildStore(ctx context.Context, d *dataset, root string, opts BuildOptions) (index.Store, []int, error) {
	repr, err := representation(opts.Representation)
	if err != nil {
		return index.Store{}, nil, err
	}
	if err := opts.Graph.Validate(); err != nil {
		return index.Store{}, nil, err
	}
	docs := len(d.Documents)
	if opts.Segments < 1 || opts.Segments > docs {
		return index.Store{}, nil, fmt.Errorf("segments=%d, want 1..%d", opts.Segments, docs)
	}
	var rows, maxChunks, maxQuery int
	for _, doc := range d.Documents {
		rows += len(doc)
		maxChunks = max(maxChunks, len(doc))
	}
	for _, q := range d.Queries {
		maxQuery = max(maxQuery, len(q))
	}
	cfg := index.Config{
		Dimensions: d.Dimensions, Representation: repr, Build: opts.Graph,
		Operational: index.OperationalLimits{
			Capacity:  index.CapacityLimits{MaxLiveVectors: max(rows, 1_000_000), MaxSegments: max(opts.Segments, 16)},
			Ingestion: index.IngestionLimits{MaxChunksPerDocument: max(maxChunks, 64)},
			Search:    index.SearchLimits{MaxQueryChunks: max(maxQuery, 64)},
		},
	}
	store, err := index.Create(ctx, root, cfg, index.CreateOptions{Limits: storeLimits})
	if err != nil {
		return index.Store{}, nil, err
	}
	idx := store.Index()
	sizes := make([]int, opts.Segments)
	start := 0
	for i := range sizes {
		size := batchSize(docs, opts.Segments, i)
		sizes[i] = size
		for _, doc := range d.Documents[start : start+size] {
			id := doc[0].Ref.DocID
			if err := idx.AddDocument(ctx, id, doc); err != nil {
				return index.Store{}, nil, fmt.Errorf("add document %q: %w", id, err)
			}
		}
		if err := idx.Commit(ctx); err != nil {
			return index.Store{}, nil, fmt.Errorf("commit batch %d: %w", i+1, err)
		}
		start += size
	}
	stats := idx.Statistics()
	if stats.Documents != docs || stats.Segments != opts.Segments || stats.LiveVectors != rows || stats.StaleVectors != 0 {
		return index.Store{}, nil, fmt.Errorf("built %+v, want %d documents, %d segments, %d live vectors and no stale rows", stats, docs, opts.Segments, rows)
	}
	return store, sizes, nil
}

func buildArtifact(ctx context.Context, dir, out string, opts BuildOptions) error {
	d, err := loadDataset(dir, true)
	if err != nil {
		return err
	}
	store, sizes, err := buildStore(ctx, d, filepath.Join(out, "store"), opts)
	if err != nil {
		return err
	}
	idx := store.Index()
	queryDir := filepath.Join(out, "queries")
	if err := os.Mkdir(queryDir, 0o755); err != nil {
		return err
	}
	for _, name := range []string{"dataset.json", "source.json", "queries.f32le"} {
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(queryDir, name), data, 0o644); err != nil {
			return err
		}
	}
	gen := store.Status().Generation
	hashes, err := storeHashes(ctx, filepath.Join(out, "store"))
	if err != nil {
		return err
	}
	a := artifact{
		Version: 1, DatasetHash: d.Hash, Config: idx.Config(), StoreHashes: hashes,
		BatchSizes: sizes, Stats: idx.Statistics(), Generation: gen.ID, ManifestHash: fmt.Sprintf("%x", gen.ManifestHash),
		GoVersion: runtime.Version(), GOOS: runtime.GOOS, GOARCH: runtime.GOARCH,
		BuildSettings: map[string]string{"vcs.revision": "unknown", "vcs.modified": "unknown", "GOEXPERIMENT": ""},
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range info.Settings {
			switch setting.Key {
			case "vcs.revision", "vcs.modified", "GOEXPERIMENT":
				a.BuildSettings[setting.Key] = setting.Value
			}
		}
	}
	data, err := json.MarshalIndent(a, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(out, "artifact.json"), data, 0o644)
}

type openedArtifact struct {
	meta  artifact
	store index.Store
	data  *dataset
}

func openArtifact(ctx context.Context, dir, loadRepr string, verifyFiles bool) (*openedArtifact, error) {
	data, err := os.ReadFile(filepath.Join(dir, "artifact.json"))
	if err != nil {
		return nil, err
	}
	var a artifact
	if err := json.Unmarshal(data, &a); err != nil {
		return nil, fmt.Errorf("artifact.json: %w", err)
	}
	if a.Version != 1 {
		return nil, fmt.Errorf("artifact version=%d, want 1", a.Version)
	}
	d, err := loadDataset(filepath.Join(dir, "queries"), false)
	if err != nil {
		return nil, err
	}
	if d.Hash != a.DatasetHash {
		return nil, fmt.Errorf("artifact dataset mismatch: got %s, expected %s", d.Hash, a.DatasetHash)
	}
	if d.Dimensions != a.Config.Dimensions {
		return nil, fmt.Errorf("artifact dimensions=%d, queries=%d", a.Config.Dimensions, d.Dimensions)
	}
	if len(a.StoreHashes) == 0 {
		return nil, fmt.Errorf("artifact.json: missing store checksums")
	}
	for i, size := range a.BatchSizes {
		want := batchSize(a.Stats.Documents, len(a.BatchSizes), i)
		if size < 1 || size != want {
			return nil, fmt.Errorf("commit %d: %d documents, expected %d", i+1, size, want)
		}
	}
	if verifyFiles {
		hashes, err := storeHashes(ctx, filepath.Join(dir, "store"))
		if err != nil {
			return nil, err
		}
		if !maps.Equal(hashes, a.StoreHashes) {
			return nil, fmt.Errorf("store files differ from artifact.json checksums")
		}
	}
	config := a.Config
	if config.Representation != vector.Float32 && config.Representation != vector.Int8 {
		return nil, fmt.Errorf("artifact.json: invalid build representation %d", config.Representation)
	}
	if loadRepr != "" {
		config.Representation, err = representation(loadRepr)
		if err != nil {
			return nil, err
		}
	}
	opts := index.OpenOptions{Limits: storeLimits, Representation: config.Representation}
	store, err := index.Open(ctx, filepath.Join(dir, "store"), opts)
	if err != nil {
		return nil, err
	}
	gen := store.Status().Generation
	if gen.ID != a.Generation || fmt.Sprintf("%x", gen.ManifestHash) != a.ManifestHash {
		return nil, fmt.Errorf("generation %d/%x, expected %d/%s", gen.ID, gen.ManifestHash, a.Generation, a.ManifestHash)
	}
	if store.Index().Config() != config || store.Index().Statistics() != a.Stats || len(a.BatchSizes) != a.Stats.Segments {
		return nil, fmt.Errorf("store configuration or statistics disagree with artifact.json")
	}
	return &openedArtifact{meta: a, store: store, data: d}, nil
}
