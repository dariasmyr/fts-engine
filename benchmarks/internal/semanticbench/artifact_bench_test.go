package semanticbench

import (
	"os"
	"path/filepath"
	"testing"
)

func BenchmarkBuild(b *testing.B) {
	checkInputs(b)
	if *datasetPath == "" {
		b.Skip("building requires -dataset")
	}
	d, err := loadDataset(*datasetPath, true)
	if err != nil {
		b.Fatal(err)
	}
	b.Logf("dataset=%s documents=%d build=%+v", d.Hash, len(d.Documents), *build)
	root := filepath.Join(b.TempDir(), "store")
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		if _, _, err := buildStore(ctx, d, root, *build); err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		if err := os.RemoveAll(root); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
	}
}
