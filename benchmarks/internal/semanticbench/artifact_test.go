package semanticbench

import (
	"context"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

var (
	datasetPath  = flag.String("dataset", "", "build a temporary index from this dataset")
	artifactPath = flag.String("artifact", "", "open this prepared artifact")
	loadRepr     = flag.String("load-repr", "", "float32 or int8 (default: build representation)")
	build        = BuildFlags(flag.CommandLine)
)

func checkInputs(t testing.TB) {
	t.Helper()
	var input bool
	flag.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "dataset", "artifact":
			input = true
			if f.Value.String() == "" {
				t.Fatalf("-%s requires a non-empty path", f.Name)
			}
		case "segments", "build-repr", "m", "ef-construction", "seed":
			if *artifactPath != "" {
				t.Fatalf("-%s cannot be used with -artifact", f.Name)
			}
		}
	})
	if !input {
		t.Skip("provide -dataset or -artifact")
	}
	if *datasetPath != "" && *artifactPath != "" {
		t.Fatal("choose either -dataset or -artifact")
	}
}

func fixture(t testing.TB, verifyFiles bool) *openedArtifact {
	t.Helper()
	checkInputs(t)
	dir := *artifactPath
	if *datasetPath != "" {
		dir = t.TempDir()
		if err := buildArtifact(t.Context(), *datasetPath, dir, *build); err != nil {
			t.Fatal(err)
		}
	}
	a, err := openArtifact(t.Context(), dir, *loadRepr, verifyFiles)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("generation=%d manifest=%s build=%s load=%s builder=%v", a.meta.Generation, a.meta.ManifestHash,
		reprName(a.meta.Config.Representation), reprName(a.store.Index().Config().Representation), a.meta.BuildSettings)
	return a
}

func reprName(r vector.Representation) string {
	if r == vector.Int8 {
		return "int8"
	}
	return "float32"
}

func TestArtifact(t *testing.T) {
	a := fixture(t, true)
	t.Logf("dataset=%s queries=%d depth=%d config=%+v stats=%+v",
		a.data.Hash, len(a.data.Queries), len(a.data.Truth[0]), a.store.Index().Config(), a.meta.Stats)
}

func TestArtifactModes(t *testing.T) {
	for _, repr := range []string{"float32", "int8"} {
		t.Run(repr, func(t *testing.T) {
			ctx := t.Context()
			src := smallDataset(t)
			if _, err := writeDatasetManifest(ctx, src, 2); err != nil {
				t.Fatal(err)
			}
			opts := defaultBuildOptions()
			opts.Segments, opts.Representation = 2, repr
			saved := filepath.Join(t.TempDir(), "saved")
			if err := Prepare(ctx, src, saved, opts); err != nil {
				t.Fatal(err)
			}
			if err := Prepare(ctx, src, saved, opts); !errors.Is(err, os.ErrExist) {
				t.Fatalf("overwrite: %v", err)
			}
			var tmp string
			t.Run("temporary", func(t *testing.T) {
				tmp = t.TempDir()
				if err := buildArtifact(ctx, src, tmp, opts); err != nil {
					t.Fatal(err)
				}
				if err := os.RemoveAll(src); err != nil {
					t.Fatal(err)
				}
				for _, load := range []string{"", "float32", "int8"} {
					a, err := openArtifact(ctx, tmp, load, true)
					if err != nil {
						t.Fatal(err)
					}
					b, err := openArtifact(ctx, saved, load, true)
					if err != nil {
						t.Fatal(err)
					}
					if !reflect.DeepEqual(a.data, b.data) || len(a.data.Documents) != 0 {
						t.Fatal("expected identical standalone query sets")
					}
					wantInt8 := load == "int8" || load == "" && repr == "int8"
					if (b.store.Index().Config().Representation == vector.Int8) != wantInt8 {
						t.Fatalf("wrong representation for load=%q", load)
					}
					for i, query := range a.data.Queries {
						x, err := a.store.Index().Search(ctx, query, 2, index.QueryConfig{})
						if err != nil {
							t.Fatal(err)
						}
						y, err := b.store.Index().Search(ctx, b.data.Queries[i], 2, index.QueryConfig{})
						if err != nil || !reflect.DeepEqual(x, y) || len(x.Hits) != 2 || x.HNSWSearches != 2*len(query) {
							t.Fatalf("query %d: temporary=%+v saved=%+v err=%v", i, x, y, err)
						}
					}
				}
			})
			if _, err := os.Stat(tmp); !os.IsNotExist(err) {
				t.Fatalf("temporary artifact still exists: %v", err)
			}
			for _, name := range []string{"store/CURRENT", "queries/queries.f32le", "artifact.json"} {
				path := filepath.Join(saved, name)
				data, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, []byte(`{"version":2}`), 0o600); err != nil {
					t.Fatal(err)
				}
				if _, err := openArtifact(ctx, saved, "", true); err == nil {
					t.Fatalf("accepted modified %s", name)
				}
				if err := os.WriteFile(path, data, 0o600); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestFailedPreparationCleansUp(t *testing.T) {
	src := smallDataset(t)
	if _, err := writeDatasetManifest(t.Context(), src, 2); err != nil {
		t.Fatal(err)
	}
	parent := t.TempDir()
	out := filepath.Join(parent, "artifact")
	opts := defaultBuildOptions()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := Prepare(ctx, src, out, opts); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled preparation: %v", err)
	}
	opts.Segments = 4
	if err := Prepare(t.Context(), src, out, opts); err == nil {
		t.Fatal("accepted more segments than documents")
	}
	if files, err := os.ReadDir(parent); err != nil || len(files) != 0 {
		t.Fatalf("unexpected files: %v, %v", files, err)
	}
}
