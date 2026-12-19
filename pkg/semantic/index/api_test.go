package index_test

import (
	"reflect"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
)

func TestPublicIndexDoesNotExposePhysicalState(t *testing.T) {
	for _, typ := range []reflect.Type{reflect.TypeFor[*index.Index](), reflect.TypeFor[*index.IndexView](), reflect.TypeFor[*index.Store]()} {
		if typ.Elem().PkgPath() != "github.com/dariasmyr/fts-engine/v2/pkg/semantic/index" {
			t.Errorf("%s is defined outside the public index package", typ)
		}
		for _, name := range []string{"Snapshot", "Vectors"} {
			if _, ok := typ.MethodByName(name); ok {
				t.Errorf("%s exposes %s", typ, name)
			}
		}
	}
	if _, ok := reflect.TypeFor[*index.Store]().MethodByName("Save"); ok {
		t.Fatal("Store exposes the candidate writer")
	}
	if reflect.TypeOf(index.New).NumIn() != 1 {
		t.Error("public constructor must not accept a persistence callback")
	}
}
