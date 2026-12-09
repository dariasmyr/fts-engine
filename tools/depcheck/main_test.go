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

func TestPublicClientsCannotUseRootInternal(t *testing.T) {
	t.Parallel()

	for _, rule := range importRules[1:] {
		t.Run(rule.ownerDescription, func(t *testing.T) {
			t.Parallel()
			pkg := listedPackage{
				ImportPath: strings.TrimSuffix(rule.ownerPrefix, "/") + "/consumer",
				Imports:    []string{contextcheckPath},
			}
			if violations := checkImportRules([]listedPackage{pkg}, rule); len(violations) != 1 {
				t.Fatalf("checkImportRules() violations = %+v, want one", violations)
			}
		})
	}
}

func TestArchitectureRulesAllowIntendedDependencies(t *testing.T) {
	t.Parallel()

	packages := []listedPackage{
		{
			ImportPath: rootModule + "/pkg/vector",
			Imports:    []string{rootModule + "/pkg/vector/internal/vecmath"},
		},
		{
			ImportPath: rootModule + "/pkg/vector/store",
			Imports: []string{
				rootModule + "/internal/contextcheck",
				rootModule + "/internal/binio",
				rootModule + "/pkg/vector",
				rootModule + "/pkg/vector/internal/vecmath",
			},
		},
		{
			ImportPath: rootModule + "/pkg/vector/internal/vecmath",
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
				rootModule + "/internal/binio",
				rootModule + "/pkg/vector/internal/hnswgraph",
				rootModule + "/pkg/vector",
				rootModule + "/pkg/vector/hnsw/internal/graphcodec",
				rootModule + "/pkg/vector/store",
			},
		},
		{
			ImportPath: rootModule + "/pkg/vector/hnsw/internal/graphcodec",
			Imports: []string{
				rootModule + "/internal/binio",
				rootModule + "/pkg/vector/internal/hnswgraph",
			},
		},
		{
			ImportPath: rootModule + "/pkg/semantic/index",
			Imports: []string{
				rootModule + "/pkg/document",
				rootModule + "/pkg/vector/hnsw",
			},
		},
		{
			ImportPath: rootModule + "/pkg/semantic/encoding",
			Imports: []string{
				rootModule + "/pkg/chunk",
				rootModule + "/pkg/embedding",
				rootModule + "/pkg/document",
				rootModule + "/pkg/semantic/index",
				rootModule + "/pkg/vector",
			},
		},
		{
			ImportPath: rootModule + "/pkg/semantic/service",
			Imports: []string{
				rootModule + "/pkg/chunk",
				rootModule + "/pkg/embedding",
				rootModule + "/pkg/document",
				rootModule + "/pkg/semantic/index",
				rootModule + "/pkg/semantic/encoding",
				rootModule + "/pkg/vector",
			},
		},
		{
			ImportPath: rootModule + "/pkg/semantic/persistence",
			Imports: []string{
				rootModule + "/internal/contextcheck",
				rootModule + "/pkg/embedding",
				rootModule + "/pkg/semantic/index",
				rootModule + "/pkg/semantic/persistence/internal/manifestcodec",
				rootModule + "/internal/binio",
				rootModule + "/internal/fsio",
				rootModule + "/pkg/semantic/service",
				rootModule + "/internal/binio/record",
				rootModule + "/pkg/semantic/persistence/internal/statecodec",
				rootModule + "/pkg/vector/hnsw",
				rootModule + "/pkg/vector/store",
			},
		},
		{
			ImportPath: rootModule + "/pkg/semantic/persistence/internal/manifestcodec",
			Imports: []string{
				"bytes",
				"io",
				rootModule + "/internal/binio",
				rootModule + "/internal/binio/record",
			},
		},
		{
			ImportPath: rootModule + "/internal/binio/record",
			Imports:    []string{rootModule + "/internal/binio"},
		},
		{
			ImportPath: rootModule + "/pkg/semantic/persistence/internal/statecodec",
			Imports: []string{
				contextcheckPath,
				rootModule + "/internal/binio",
				rootModule + "/pkg/document",
				rootModule + "/pkg/semantic/index",
				rootModule + "/pkg/semantic/service",
				rootModule + "/internal/binio/record",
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
			to:   rootModule + "/internal/binio",
			rule: "internal/contextcheck",
		},
		{
			name: "contextcheck exception does not include subpackages",
			from: rootModule + "/pkg/semantic/persistence/internal/statecodec",
			to:   contextcheckPath + "/other",
			rule: "statecodec",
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
			to:   rootModule + "/pkg/semantic/persistence",
			rule: "pkg/vector/hnsw",
		},
		{
			name: "semantic to persistence",
			from: rootModule + "/pkg/semantic/index",
			to:   rootModule + "/pkg/semantic/persistence",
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
			to:   rootModule + "/pkg/semantic/persistence",
			rule: "semantic service",
		},
		{
			name: "state codec to public persistence",
			from: rootModule + "/pkg/semantic/persistence/internal/statecodec",
			to:   rootModule + "/pkg/semantic/persistence",
			rule: "statecodec",
		},
		{
			name: "persistence to unrelated package",
			from: rootModule + "/pkg/semantic/persistence",
			to:   rootModule + "/pkg/filter",
			rule: "pkg/semantic/persistence",
		},
		{
			name: "vector to store",
			from: rootModule + "/pkg/vector",
			to:   rootModule + "/pkg/vector/store",
			rule: "pkg/vector",
		},
		{
			name: "store to dot kernel",
			from: rootModule + "/pkg/vector/store",
			to:   rootModule + "/pkg/vector/internal/dot",
			rule: "pkg/vector/store",
		},
		{name: "store cannot import HNSW", from: rootModule + "/pkg/vector/store", to: rootModule + "/pkg/vector/hnsw", rule: "pkg/vector/store"},
		{name: "encoding cannot open files", from: rootModule + "/pkg/semantic/encoding", to: "os", rule: "semantic encoding"},
		{name: "semantic index to FTS", from: rootModule + "/pkg/semantic/index", to: rootModule + "/pkg/fts", rule: "semantic index"},
		{name: "encoding to FTS", from: rootModule + "/pkg/semantic/encoding", to: rootModule + "/pkg/fts", rule: "semantic encoding"},
		{name: "service to FTS", from: rootModule + "/pkg/semantic/service", to: rootModule + "/pkg/fts", rule: "semantic service"},
		{name: "state codec to FTS", from: rootModule + "/pkg/semantic/persistence/internal/statecodec", to: rootModule + "/pkg/fts", rule: "statecodec"},
		{name: "document to FTS", from: rootModule + "/pkg/document", to: rootModule + "/pkg/fts", rule: "pkg/document"},
		{name: "document to semantic", from: rootModule + "/pkg/document", to: rootModule + "/pkg/semantic/index", rule: "pkg/document"},
		{name: "FTS core to persistence", from: rootModule + "/pkg/fts", to: rootModule + "/pkg/fts/persistence", rule: "pkg/fts"},
		{name: "fsio to domain", from: rootModule + "/internal/fsio", to: rootModule + "/pkg/document", rule: "fsio"},
		{name: "binio to domain", from: rootModule + "/internal/binio", to: rootModule + "/pkg/semantic/index", rule: "binio"},
		{name: "document contract grants no child packages", from: rootModule + "/pkg/semantic/index", to: rootModule + "/pkg/document/child", rule: "semantic index"},
		{name: "CSR cannot import the traversal algorithm", from: rootModule + "/pkg/vector/internal/hnswgraph", to: rootModule + "/pkg/vector/hnsw", rule: "hnswgraph"},
		{
			name: "vecmath to vector",
			from: rootModule + "/pkg/vector/internal/vecmath",
			to:   rootModule + "/pkg/vector",
			rule: "pkg/vector/internal/vecmath",
		},
		{
			name: "graph codec to hnsw",
			from: rootModule + "/pkg/vector/hnsw/internal/graphcodec",
			to:   rootModule + "/pkg/vector/hnsw",
			rule: "pkg/vector/hnsw/internal/graphcodec",
		},
		{
			name: "exact search to hnsw",
			from: benchmarksModule + "/internal/vectorsearch/exact",
			to:   rootModule + "/pkg/vector/hnsw",
			rule: "exact search is independent of HNSW",
		},
		{
			name: "current codec to manifest codec",
			from: rootModule + "/pkg/semantic/persistence/internal/currentcodec",
			to:   rootModule + "/pkg/semantic/persistence/internal/manifestcodec",
			rule: "currentcodec",
		},
		{
			name: "manifest codec to current codec",
			from: rootModule + "/pkg/semantic/persistence/internal/manifestcodec",
			to:   rootModule + "/pkg/semantic/persistence/internal/currentcodec",
			rule: "manifestcodec",
		},
		{
			name: "manifest codec to persistence",
			from: rootModule + "/pkg/semantic/persistence/internal/manifestcodec",
			to:   rootModule + "/pkg/semantic/persistence",
			rule: "manifestcodec",
		},
		{
			name: "semantic persistence to fts persistence",
			from: rootModule + "/pkg/semantic/persistence",
			to:   rootModule + "/pkg/fts/persistence",
			rule: "pkg/semantic/persistence",
		},
		{
			name: "manifest codec to statecodec",
			from: rootModule + "/pkg/semantic/persistence/internal/manifestcodec",
			to:   rootModule + "/pkg/semantic/persistence/internal/statecodec",
			rule: "manifestcodec",
		},
		{
			name: "statecodec to manifest codec",
			from: rootModule + "/pkg/semantic/persistence/internal/statecodec",
			to:   rootModule + "/pkg/semantic/persistence/internal/manifestcodec",
			rule: "statecodec",
		},
		{
			name: "record codec to manifest codec",
			from: rootModule + "/internal/binio/record",
			to:   rootModule + "/pkg/semantic/persistence/internal/manifestcodec",
			rule: "record",
		},
		{
			name: "record codec to filesystem",
			from: rootModule + "/internal/binio/record",
			to:   "os",
			rule: "record",
		},
		{
			name: "manifest codec to filesystem",
			from: rootModule + "/pkg/semantic/persistence/internal/manifestcodec",
			to:   "os",
			rule: "manifestcodec",
		},
		{
			name: "manifest codec to semantic encoding",
			from: rootModule + "/pkg/semantic/persistence/internal/manifestcodec",
			to:   rootModule + "/pkg/semantic/encoding",
			rule: "manifestcodec",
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

	if packageMatches(rootModule+"/pkg/ftsbuiltin", rootModule+"/pkg/fts") {
		t.Fatal("fts prefix matched ftsbuiltin sibling")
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
		{ImportPath: rootModule + "/internal/fsio"},
		{ImportPath: rootModule + "/pkg/index/newfeature"},
		{ImportPath: rootModule + "/examples/example"},
	}
	violations := checkArchitectureCoverage(packages, architectureRules)
	if len(violations) != 1 {
		t.Fatalf("checkArchitectureCoverage() violations = %+v, want one", violations)
	}
	if violations[0].from != rootModule+"/pkg/index/newfeature" {
		t.Fatalf("coverage violation = %+v, want pkg/index/newfeature", violations[0])
	}
}
