package main

import (
	"strings"
	"testing"
)

func TestBenchmarksModuleMatchesRootMajorVersion(t *testing.T) {
	t.Parallel()

	if benchmarksModule != rootModule+"/benchmarks" {
		t.Fatalf("benchmarksModule = %q, want %q", benchmarksModule, rootModule+"/benchmarks")
	}
}

func TestImportRulesAllowSharedContextcheck(t *testing.T) {
	t.Parallel()

	for _, rule := range importRules {
		t.Run(rule.ownerDescription, func(t *testing.T) {
			t.Parallel()
			pkg := listedPackage{
				ImportPath: strings.TrimSuffix(rule.ownerPrefix, "/") + "/consumer",
				Imports:    []string{contextcheckPath},
			}
			if violations := checkImportRules([]listedPackage{pkg}, rule); len(violations) != 0 {
				t.Fatalf("checkImportRules() violations = %+v, want none", violations)
			}
		})
	}
}

func TestArchitectureRulesAllowIntendedDependencies(t *testing.T) {
	t.Parallel()

	packages := []listedPackage{
		{
			ImportPath: rootModule + "/pkg/vector",
			Imports:    []string{rootModule + "/pkg/vector/internal/dense"},
		},
		{
			ImportPath: rootModule + "/pkg/vector/matrix",
			Imports: []string{
				rootModule + "/internal/contextcheck",
				rootModule + "/internal/format",
				rootModule + "/pkg/vector",
				rootModule + "/pkg/vector/internal/dense",
			},
		},
		{
			ImportPath: rootModule + "/pkg/vector/internal/dense",
			Imports:    []string{rootModule + "/pkg/vector/internal/dot"},
		},
		{
			ImportPath: rootModule + "/pkg/embedding/ollama",
			Imports: []string{
				rootModule + "/pkg/embedding",
			},
		},
		{
			ImportPath: rootModule + "/pkg/vector/hnsw",
			Imports: []string{
				rootModule + "/internal/format",
				rootModule + "/internal/hnswgraph",
				rootModule + "/pkg/vector",
				rootModule + "/pkg/vector/hnsw/internal/graph",
				rootModule + "/pkg/vector/matrix",
			},
		},
		{
			ImportPath: rootModule + "/pkg/vector/hnsw/internal/graph",
			Imports: []string{
				rootModule + "/internal/format",
				rootModule + "/internal/hnswgraph",
			},
		},
		{
			ImportPath: rootModule + "/pkg/semantic/index",
			Imports: []string{
				rootModule + "/pkg/fts",
				rootModule + "/pkg/vector/hnsw",
			},
		},
		{
			ImportPath: rootModule + "/pkg/semantic/encoding",
			Imports: []string{
				rootModule + "/pkg/chunk",
				rootModule + "/pkg/embedding",
				rootModule + "/pkg/fts",
				rootModule + "/pkg/semantic/index",
				rootModule + "/pkg/vector",
			},
		},
		{
			ImportPath: rootModule + "/pkg/semantic/service",
			Imports: []string{
				rootModule + "/pkg/chunk",
				rootModule + "/pkg/embedding",
				rootModule + "/pkg/fts",
				rootModule + "/pkg/semantic/index",
				rootModule + "/pkg/semantic/encoding",
				rootModule + "/pkg/vector",
			},
		},
		{
			ImportPath: rootModule + "/pkg/semanticpersist",
			Imports: []string{
				rootModule + "/internal/contextcheck",
				rootModule + "/pkg/embedding",
				rootModule + "/pkg/semantic/index",
				rootModule + "/pkg/semanticpersist/internal/generationformat",
				rootModule + "/pkg/semanticpersist/internal/storage",
				rootModule + "/pkg/vector/hnsw",
			},
		},
		{
			ImportPath: rootModule + "/pkg/semanticpersist/internal/storage",
			Imports: []string{
				rootModule + "/internal/contextcheck",
				rootModule + "/internal/format",
				rootModule + "/internal/persistfs",
				rootModule + "/pkg/semantic/index",
				rootModule + "/pkg/semantic/service",
				rootModule + "/pkg/semanticpersist/internal/generationformat",
				rootModule + "/pkg/semanticpersist/internal/recordcodec",
				rootModule + "/pkg/semanticpersist/internal/ssta",
				rootModule + "/pkg/vector/hnsw",
				rootModule + "/pkg/vector/matrix",
			},
		},
		{
			ImportPath: rootModule + "/pkg/semanticpersist/internal/generationformat",
			Imports: []string{
				"bytes",
				"io",
				rootModule + "/internal/format",
				rootModule + "/pkg/semanticpersist/internal/recordcodec",
			},
		},
		{
			ImportPath: rootModule + "/pkg/semanticpersist/internal/recordcodec",
			Imports:    []string{rootModule + "/internal/format"},
		},
		{
			ImportPath: rootModule + "/pkg/semanticpersist/internal/ssta",
			Imports: []string{
				contextcheckPath,
				rootModule + "/internal/format",
				rootModule + "/pkg/fts",
				rootModule + "/pkg/semantic/index",
				rootModule + "/pkg/semantic/service",
				rootModule + "/pkg/semanticpersist/internal/recordcodec",
				rootModule + "/pkg/vector",
			},
		},
	}

	if violations := checkArchitectureRules(packages, architectureRules); len(violations) != 0 {
		t.Fatalf("checkArchitectureRules() violations = %+v, want none", violations)
	}
}

func TestArchitectureRulesRejectForbiddenEdges(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		from string
		to   string
		rule string
	}{
		{
			name: "contextcheck to another repository package",
			from: contextcheckPath,
			to:   rootModule + "/internal/format",
			rule: "internal/contextcheck",
		},
		{
			name: "contextcheck exception does not include subpackages",
			from: rootModule + "/pkg/semanticpersist/internal/ssta",
			to:   contextcheckPath + "/other",
			rule: "ssta",
		},
		{
			name: "vector to semantic",
			from: rootModule + "/pkg/vector",
			to:   rootModule + "/pkg/semantic/index",
			rule: "pkg/vector",
		},
		{
			name: "hnsw to semantic persistence",
			from: rootModule + "/pkg/vector/hnsw",
			to:   rootModule + "/pkg/semanticpersist",
			rule: "pkg/vector/hnsw",
		},
		{
			name: "semantic to persistence",
			from: rootModule + "/pkg/semantic/index",
			to:   rootModule + "/pkg/semanticpersist",
			rule: "semantic index domain",
		},
		{
			name: "semantic to encoding",
			from: rootModule + "/pkg/semantic/index",
			to:   rootModule + "/pkg/semantic/encoding",
			rule: "semantic index domain",
		},
		{
			name: "semantic to service",
			from: rootModule + "/pkg/semantic/index",
			to:   rootModule + "/pkg/semantic/service",
			rule: "semantic index domain",
		},
		{
			name: "encoding to service",
			from: rootModule + "/pkg/semantic/encoding",
			to:   rootModule + "/pkg/semantic/service",
			rule: "semantic encoding",
		},
		{
			name: "service to persistence",
			from: rootModule + "/pkg/semantic/service",
			to:   rootModule + "/pkg/semanticpersist",
			rule: "semantic service",
		},
		{
			name: "semantic storage to public persistence",
			from: rootModule + "/pkg/semanticpersist/internal/storage",
			to:   rootModule + "/pkg/semanticpersist",
			rule: "pkg/semanticpersist/internal/storage",
		},
		{
			name: "persistence to unrelated package",
			from: rootModule + "/pkg/semanticpersist",
			to:   rootModule + "/pkg/filter",
			rule: "pkg/semanticpersist",
		},
		{
			name: "vector to matrix",
			from: rootModule + "/pkg/vector",
			to:   rootModule + "/pkg/vector/matrix",
			rule: "pkg/vector",
		},
		{
			name: "matrix to dot kernel",
			from: rootModule + "/pkg/vector/matrix",
			to:   rootModule + "/pkg/vector/internal/dot",
			rule: "pkg/vector/matrix",
		},
		{
			name: "dense to vector",
			from: rootModule + "/pkg/vector/internal/dense",
			to:   rootModule + "/pkg/vector",
			rule: "pkg/vector/internal/dense",
		},
		{
			name: "graph codec to hnsw",
			from: rootModule + "/pkg/vector/hnsw/internal/graph",
			to:   rootModule + "/pkg/vector/hnsw",
			rule: "pkg/vector/hnsw/internal/graph",
		},
		{
			name: "exact search to hnsw",
			from: benchmarksModule + "/internal/vectorsearch/exact",
			to:   rootModule + "/pkg/vector/hnsw",
			rule: "exact search is independent of HNSW",
		},
		{
			name: "generation format to storage",
			from: rootModule + "/pkg/semanticpersist/internal/generationformat",
			to:   rootModule + "/pkg/semanticpersist/internal/storage",
			rule: "generationformat",
		},
		{
			name: "semantic storage to fts persistence",
			from: rootModule + "/pkg/semanticpersist/internal/storage",
			to:   rootModule + "/pkg/ftspersist",
			rule: "pkg/semanticpersist/internal/storage",
		},
		{
			name: "generation format to ssta",
			from: rootModule + "/pkg/semanticpersist/internal/generationformat",
			to:   rootModule + "/pkg/semanticpersist/internal/ssta",
			rule: "generationformat",
		},
		{
			name: "ssta to generation format",
			from: rootModule + "/pkg/semanticpersist/internal/ssta",
			to:   rootModule + "/pkg/semanticpersist/internal/generationformat",
			rule: "ssta",
		},
		{
			name: "record codec to generation format",
			from: rootModule + "/pkg/semanticpersist/internal/recordcodec",
			to:   rootModule + "/pkg/semanticpersist/internal/generationformat",
			rule: "recordcodec",
		},
		{
			name: "record codec to filesystem",
			from: rootModule + "/pkg/semanticpersist/internal/recordcodec",
			to:   "os",
			rule: "recordcodec",
		},
		{
			name: "generation format to filesystem",
			from: rootModule + "/pkg/semanticpersist/internal/generationformat",
			to:   "os",
			rule: "generationformat",
		},
		{
			name: "generation format to semantic encoding",
			from: rootModule + "/pkg/semanticpersist/internal/generationformat",
			to:   rootModule + "/pkg/semantic/encoding",
			rule: "generationformat",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			violations := checkArchitectureRules([]listedPackage{{
				ImportPath: tt.from,
				Imports:    []string{tt.to},
			}}, architectureRules)
			if len(violations) != 1 {
				t.Fatalf("checkArchitectureRules() returned %d violations, want 1: %+v", len(violations), violations)
			}
			if violations[0].from != tt.from || violations[0].to != tt.to || !strings.Contains(violations[0].rule, tt.rule) {
				t.Fatalf("violation = %+v, want edge %s -> %s and rule containing %q", violations[0], tt.from, tt.to, tt.rule)
			}
		})
	}
}

func TestArchitectureRulePackageMatchingUsesBoundaries(t *testing.T) {
	t.Parallel()

	if packageMatches(rootModule+"/pkg/semanticpersist", rootModule+"/pkg/semantic") {
		t.Fatal("semantic prefix matched semanticpersist sibling")
	}
	if !packageMatches(rootModule+"/pkg/vector/hnsw", rootModule+"/pkg/vector") {
		t.Fatal("vector prefix did not match vector/hnsw child")
	}
}

func TestArchitectureCoverageRequiresRulesForNewPackages(t *testing.T) {
	t.Parallel()

	packages := []listedPackage{
		{ImportPath: rootModule + "/pkg/vector"},
		{ImportPath: rootModule + "/pkg/index/flat"},
		{ImportPath: rootModule + "/internal/persistfs"},
		{ImportPath: rootModule + "/pkg/newfeature"},
		{ImportPath: rootModule + "/examples/example"},
	}
	violations := checkArchitectureCoverage(packages, architectureRules)
	if len(violations) != 1 {
		t.Fatalf("checkArchitectureCoverage() violations = %+v, want one", violations)
	}
	if violations[0].from != rootModule+"/pkg/newfeature" {
		t.Fatalf("coverage violation = %+v, want pkg/newfeature", violations[0])
	}
}
