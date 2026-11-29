package main

import (
	"bytes"
	"cmp"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
)

const (
	rootModule       = "github.com/dariasmyr/fts-engine/v2"
	demoModule       = "github.com/dariasmyr/fts-engine/demo"
	benchmarksModule = "github.com/dariasmyr/fts-engine/v2/benchmarks"
)

type listedPackage struct {
	ImportPath string
	Imports    []string
	Standard   bool
	Error      *struct {
		Err string
	}
}

type importRule struct {
	ownerPrefix      string
	ownerDescription string
	allowedPrefixes  []string
	rule             string
	hint             string
}

type architectureRule struct {
	owner                     string
	ownerTree                 bool
	restrictRepositoryImports bool
	allowedRepositoryImports  []string
	forbiddenImports          []string
	rule                      string
	hint                      string
}

type violation struct {
	from   string
	to     string
	rule   string
	hint   string
	detail string
}

var importRules = []importRule{
	{
		ownerPrefix:      rootModule + "/pkg/",
		ownerDescription: "pkg/*",
		allowedPrefixes:  []string{rootModule + "/pkg/", rootModule + "/internal/"},
		rule:             "pkg/* may import pkg/* and root internal/* within the repository",
		hint:             "keep library implementation inside pkg/* or root internal/*; move app-specific code into demo/ or benchmarks/",
	},
	{
		ownerPrefix:      rootModule + "/examples/",
		ownerDescription: "examples/*",
		allowedPrefixes:  []string{rootModule + "/pkg/"},
		rule:             "examples/* may import only public pkg/* from the repository",
		hint:             "rewrite the example to use the public library surface only",
	},
	{
		ownerPrefix:      demoModule,
		ownerDescription: "demo/*",
		allowedPrefixes:  []string{rootModule + "/pkg/", demoModule + "/internal/"},
		rule:             "demo/* may import only public pkg/* and demo/internal/*",
		hint:             "move the dependency into demo/internal/* or consume a public pkg/* package instead",
	},
	{
		ownerPrefix:      benchmarksModule,
		ownerDescription: "benchmarks/*",
		allowedPrefixes:  []string{rootModule + "/pkg/", benchmarksModule + "/internal/", benchmarksModule + "/adapters/"},
		rule:             "benchmarks/* may import only public pkg/* and benchmark-owned packages",
		hint:             "keep benchmark-only implementation inside benchmarks/internal/* or benchmarks/adapters/*",
	},
}

var architectureRules = []architectureRule{
	repositoryRule(rootModule + "/internal/contextcheck"),
	repositoryRule(rootModule + "/internal/fnv"),
	repositoryRule(rootModule + "/internal/format"),
	repositoryRule(rootModule+"/internal/ordinalset", rootModule+"/pkg/vector"),
	repositoryRule(rootModule + "/internal/persistfs"),
	repositoryRule(rootModule+"/internal/sealedstate", rootModule+"/pkg/fts"),
	repositoryRule(rootModule + "/pkg/chunk"),
	{
		owner:                     rootModule + "/pkg/embedding",
		ownerTree:                 true,
		restrictRepositoryImports: true,
		allowedRepositoryImports:  []string{rootModule + "/pkg/embedding"},
		rule:                      "embedding clients may depend only on provider-neutral embedding contracts",
		hint:                      "keep embedding transports independent from semantic indexing and encoding",
	},
	repositoryRule(rootModule+"/pkg/filter", rootModule+"/internal/fnv"),
	repositoryRule(rootModule+"/pkg/fts", rootModule+"/pkg/posting"),
	repositoryRule(
		rootModule+"/pkg/ftsbuiltin",
		rootModule+"/pkg/filter",
		rootModule+"/pkg/fts",
		rootModule+"/pkg/index",
	),
	repositoryRule(rootModule+"/pkg/ftse", rootModule+"/pkg/posting"),
	repositoryRule(
		rootModule+"/pkg/ftspersist",
		rootModule+"/internal/persistfs",
		rootModule+"/internal/sealedstate",
		rootModule+"/pkg/fts",
		rootModule+"/pkg/ftse",
		rootModule+"/pkg/posting",
	),
	repositoryRule(
		rootModule+"/pkg/ftspreset",
		rootModule+"/pkg/fts",
		rootModule+"/pkg/textproc",
	),
	repositoryRule(rootModule+"/pkg/ftsstats", rootModule+"/pkg/fts"),
	{
		owner:                     rootModule + "/pkg/index",
		ownerTree:                 true,
		restrictRepositoryImports: true,
		allowedRepositoryImports: []string{
			rootModule + "/internal/fnv",
			rootModule + "/pkg/fts",
			rootModule + "/pkg/posting",
		},
		rule: "index implementations may depend only on fts, posting, and internal hashing primitives",
		hint: "keep index implementations below service, persistence, and adapter packages",
	},
	repositoryRule(rootModule + "/pkg/posting"),
	repositoryRule(rootModule+"/pkg/presence", rootModule+"/pkg/posting"),
	repositoryRule(
		rootModule+"/pkg/segmentbundle",
		rootModule+"/internal/sealedstate",
		rootModule+"/pkg/fts",
		rootModule+"/pkg/ftse",
		rootModule+"/pkg/posting",
	),
	{
		owner:                     rootModule + "/pkg/semantic/index",
		restrictRepositoryImports: true,
		allowedRepositoryImports: []string{
			rootModule + "/internal/contextcheck",
			rootModule + "/internal/ordinalset",
			rootModule + "/pkg/fts",
			rootModule + "/pkg/vector",
		},
		forbiddenImports: []string{
			"os",
			"path/filepath",
			rootModule + "/pkg/semantic/encoding",
			rootModule + "/pkg/semantic/service",
			rootModule + "/pkg/semanticpersist",
		},
		rule: "semantic index domain must remain below encoding, service, and persistence",
		hint: "move input adaptation to semantic/encoding, orchestration to semantic/service, or disk I/O to semanticpersist",
	},
	{
		owner:                     rootModule + "/pkg/semantic/service",
		restrictRepositoryImports: true,
		allowedRepositoryImports: []string{
			rootModule + "/pkg/chunk",
			rootModule + "/pkg/embedding",
			rootModule + "/pkg/fts",
			rootModule + "/pkg/semantic/index",
			rootModule + "/pkg/semantic/encoding",
			rootModule + "/pkg/vector",
			rootModule + "/pkg/vector/hnsw",
		},
		forbiddenImports: []string{rootModule + "/pkg/semanticpersist"},
		rule:             "semantic service may orchestrate encoding and index operations but must not depend on persistence",
		hint:             "keep generation storage and filesystem lifecycle in semanticpersist",
	},
	{
		owner:                     rootModule + "/pkg/semantic/encoding",
		restrictRepositoryImports: true,
		allowedRepositoryImports: []string{
			rootModule + "/pkg/chunk",
			rootModule + "/pkg/embedding",
			rootModule + "/pkg/fts",
			rootModule + "/pkg/semantic/index",
			rootModule + "/pkg/vector",
		},
		forbiddenImports: []string{
			rootModule + "/pkg/semantic/service",
			rootModule + "/pkg/semanticpersist",
		},
		rule: "semantic encoding is an input adapter below service and persistence",
		hint: "keep orchestration in semantic/service and disk I/O in semanticpersist",
	},
	repositoryRule(
		rootModule+"/pkg/semanticpersist",
		rootModule+"/internal/contextcheck",
		rootModule+"/internal/format",
		rootModule+"/pkg/embedding",
		rootModule+"/pkg/semantic/index",
		rootModule+"/pkg/semantic/service",
		rootModule+"/pkg/semanticpersist/internal/generationformat",
		rootModule+"/pkg/semanticpersist/internal/ssta",
		rootModule+"/pkg/semanticpersist/internal/storage",
		rootModule+"/pkg/semanticpersist/internal/storagefiles",
		rootModule+"/pkg/vector",
	),
	repositoryRule(
		rootModule+"/pkg/semanticpersist/internal/storage",
		rootModule+"/internal/persistfs",
		rootModule+"/pkg/semantic/index",
		rootModule+"/pkg/semanticpersist/internal/storage/generationstore",
		rootModule+"/pkg/semanticpersist/internal/storage/segment",
		rootModule+"/pkg/semanticpersist/internal/storagefiles",
		rootModule+"/pkg/semanticpersist/internal/generationformat",
	),
	repositoryRule(
		rootModule+"/pkg/semanticpersist/internal/storage/generationstore",
		rootModule+"/internal/contextcheck",
		rootModule+"/internal/format",
		rootModule+"/internal/persistfs",
		rootModule+"/pkg/semantic/index",
		rootModule+"/pkg/semanticpersist/internal/generationformat",
		rootModule+"/pkg/semanticpersist/internal/ssta",
		rootModule+"/pkg/semanticpersist/internal/storagefiles",
		rootModule+"/pkg/semanticpersist/internal/storage/segment",
		rootModule+"/pkg/vector/matrix",
	),
	repositoryRule(
		rootModule+"/pkg/semanticpersist/internal/storage/segment",
		rootModule+"/internal/format",
		rootModule+"/internal/persistfs",
		rootModule+"/pkg/semanticpersist/internal/generationformat",
		rootModule+"/pkg/semanticpersist/internal/storagefiles",
		rootModule+"/pkg/vector/hnsw",
		rootModule+"/pkg/vector/matrix",
	),
	repositoryRule(
		rootModule+"/pkg/semanticpersist/internal/storagefiles",
		rootModule+"/internal/format",
		rootModule+"/internal/persistfs",
		rootModule+"/pkg/semantic/index",
		rootModule+"/pkg/semantic/service",
		rootModule+"/pkg/semanticpersist/internal/generationformat",
		rootModule+"/pkg/semanticpersist/internal/recordcodec",
		rootModule+"/pkg/semanticpersist/internal/ssta",
		rootModule+"/pkg/vector/hnsw",
		rootModule+"/pkg/vector/matrix",
	),
	wireRule(rootModule+"/pkg/semanticpersist/internal/recordcodec", nil, rootModule+"/internal/format"),
	wireRule(
		rootModule+"/pkg/semanticpersist/internal/generationformat",
		nil,
		rootModule+"/internal/format",
		rootModule+"/pkg/semanticpersist/internal/recordcodec",
	),
	wireRule(
		rootModule+"/pkg/semanticpersist/internal/ssta",
		[]string{rootModule + "/pkg/vector/hnsw", rootModule + "/pkg/vector/matrix"},
		rootModule+"/internal/format",
		rootModule+"/internal/ordinalset",
		rootModule+"/pkg/fts",
		rootModule+"/pkg/semantic/index",
		rootModule+"/pkg/semantic/service",
		rootModule+"/pkg/semanticpersist/internal/recordcodec",
		rootModule+"/pkg/vector",
	),
	repositoryRule(rootModule+"/pkg/textproc", rootModule+"/pkg/fts"),
	repositoryRule(rootModule+"/pkg/vector", rootModule+"/pkg/vector/internal/dense"),
	{
		owner:                     rootModule + "/pkg/vector/matrix",
		restrictRepositoryImports: true,
		allowedRepositoryImports: []string{
			rootModule + "/internal/contextcheck",
			rootModule + "/internal/format",
			rootModule + "/pkg/vector",
		},
		forbiddenImports: []string{rootModule + "/pkg/vector/internal/dot"},
		rule:             "pkg/vector/matrix must use dense for distance calculation",
		hint:             "keep dot kernel selection in pkg/vector/internal/dense",
	},
	repositoryRule(rootModule+"/internal/hnswgraph", rootModule+"/pkg/vector"),
	repositoryRule(
		rootModule+"/pkg/vector/hnsw",
		rootModule+"/internal/format",
		rootModule+"/internal/hnswgraph",
		rootModule+"/pkg/vector",
	),
	wireRule(
		rootModule+"/pkg/vector/hnsw/internal/graph",
		[]string{rootModule + "/pkg/vector/hnsw", rootModule + "/pkg/vector/matrix"},
		rootModule+"/internal/format",
		rootModule+"/internal/hnswgraph",
		rootModule+"/pkg/vector",
	),
	repositoryRule(rootModule+"/pkg/vector/internal/dense", rootModule+"/pkg/vector/internal/dot"),
	repositoryRule(rootModule + "/pkg/vector/internal/dot"),
	{
		owner:            benchmarksModule + "/internal/vectorsearch/exact",
		forbiddenImports: []string{rootModule + "/pkg/vector/hnsw"},
		rule:             "exact search is independent of HNSW",
		hint:             "use the shared vector contracts without importing HNSW",
	},
}

func repositoryRule(owner string, allowed ...string) architectureRule {
	return architectureRule{
		owner:                     owner,
		restrictRepositoryImports: true,
		allowedRepositoryImports:  allowed,
		rule:                      owner + " has an explicit repository dependency allowlist",
		hint:                      "add the dependency only after assigning it an intentional architectural direction",
	}
}

func wireRule(owner string, forbidden []string, allowed ...string) architectureRule {
	rule := repositoryRule(owner, allowed...)
	rule.forbiddenImports = append([]string{"os", "path/filepath", "syscall"}, forbidden...)
	rule.hint = "keep filesystem operations outside the wire codec"
	return rule
}

func main() {
	rootDir, err := os.Getwd()
	if err != nil {
		fatalf("resolve working directory: %v", err)
	}

	var violations []violation

	packagesByModule := map[string][]listedPackage{}
	for _, moduleDir := range []string{".", "demo", "benchmarks"} {
		pkgs, err := listPackages(rootDir, moduleDir)
		if err != nil {
			fatalf("list packages for %s: %v", moduleDir, err)
		}
		packagesByModule[moduleDir] = pkgs
	}

	violations = append(violations, checkImportRules(packagesByModule["."], importRules[0])...)
	violations = append(violations, checkImportRules(packagesByModule["."], importRules[1])...)
	violations = append(violations, checkImportRules(packagesByModule["demo"], importRules[2])...)
	violations = append(violations, checkImportRules(packagesByModule["benchmarks"], importRules[3])...)
	violations = append(violations, checkArchitectureRules(packagesByModule["."], architectureRules)...)
	violations = append(violations, checkArchitectureRules(packagesByModule["benchmarks"], architectureRules)...)
	violations = append(violations, checkArchitectureCoverage(packagesByModule["."], architectureRules)...)

	if len(violations) == 0 {
		fmt.Println("depcheck: ok")
		return
	}

	slices.SortFunc(violations, func(a, b violation) int {
		if a.from != b.from {
			return cmp.Compare(a.from, b.from)
		}
		if a.to != b.to {
			return cmp.Compare(a.to, b.to)
		}
		return cmp.Compare(a.rule, b.rule)
	})

	for _, v := range violations {
		fmt.Fprintf(os.Stderr, "%s imports %s: %s", v.from, v.to, v.rule)
		if v.detail != "" {
			fmt.Fprintf(os.Stderr, " (%s)", v.detail)
		}
		if v.hint != "" {
			fmt.Fprintf(os.Stderr, ". %s", v.hint)
		}
		fmt.Fprintln(os.Stderr)
	}
	os.Exit(1)
}
func checkImportRules(pkgs []listedPackage, rule importRule) []violation {
	var violations []violation
	for _, pkg := range pkgs {
		if !strings.HasPrefix(pkg.ImportPath, rule.ownerPrefix) {
			continue
		}
		for _, imp := range pkg.Imports {
			if allowedImport(imp, rule.allowedPrefixes) {
				continue
			}
			if strings.HasPrefix(imp, rootModule) {
				violations = append(violations, violation{
					from:   pkg.ImportPath,
					to:     imp,
					rule:   rule.rule,
					hint:   rule.hint,
					detail: fmt.Sprintf("%s must stay within its allowed dependency boundary", rule.ownerDescription),
				})
			}
		}
	}
	return violations
}

func allowedImport(imp string, allowedPrefixes []string) bool {
	if imp == "C" || !strings.HasPrefix(imp, rootModule) {
		return true
	}
	for _, allowedPrefix := range allowedPrefixes {
		if strings.HasPrefix(imp, allowedPrefix) {
			return true
		}
	}
	return false
}

func checkArchitectureRules(pkgs []listedPackage, rules []architectureRule) []violation {
	var violations []violation
	for _, pkg := range pkgs {
		for _, rule := range rules {
			if !ruleOwnsPackage(rule, pkg.ImportPath) {
				continue
			}
			for _, imp := range pkg.Imports {
				if architectureImportAllowed(rule, imp) {
					continue
				}
				violations = append(violations, violation{
					from: pkg.ImportPath,
					to:   imp,
					rule: rule.rule,
					hint: rule.hint,
				})
			}
		}
	}
	return violations
}

func ruleOwnsPackage(rule architectureRule, importPath string) bool {
	if rule.ownerTree {
		return packageMatches(importPath, rule.owner)
	}
	return importPath == rule.owner
}

func architectureImportAllowed(rule architectureRule, imp string) bool {
	for _, forbidden := range rule.forbiddenImports {
		if packageMatches(imp, forbidden) {
			return false
		}
	}
	if !rule.restrictRepositoryImports || !packageMatches(imp, rootModule) {
		return true
	}
	for _, allowed := range rule.allowedRepositoryImports {
		if packageMatches(imp, allowed) {
			return true
		}
	}
	return false
}

func checkArchitectureCoverage(pkgs []listedPackage, rules []architectureRule) []violation {
	var violations []violation
	for _, pkg := range pkgs {
		if !packageMatches(pkg.ImportPath, rootModule+"/pkg") &&
			!packageMatches(pkg.ImportPath, rootModule+"/internal") {
			continue
		}
		covered := false
		for _, rule := range rules {
			if ruleOwnsPackage(rule, pkg.ImportPath) {
				covered = true
				break
			}
		}
		if !covered {
			violations = append(violations, violation{
				from: pkg.ImportPath,
				rule: "package has no architecture dependency rule",
				hint: "add an explicit repository dependency allowlist for the new package",
			})
		}
	}
	return violations
}

func packageMatches(importPath, packagePrefix string) bool {
	return importPath == packagePrefix || strings.HasPrefix(importPath, packagePrefix+"/")
}

func listPackages(rootDir, moduleDir string) ([]listedPackage, error) {
	cmd := exec.Command("go", "list", "-json", "./...")
	cmd.Dir = filepath.Join(rootDir, moduleDir)

	out, err := cmd.Output()
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			return nil, fmt.Errorf("%w: %s", err, strings.TrimSpace(string(ee.Stderr)))
		}
		return nil, err
	}

	dec := json.NewDecoder(bytes.NewReader(out))
	var pkgs []listedPackage
	for {
		var pkg listedPackage
		if err := dec.Decode(&pkg); err != nil {
			if err.Error() == "EOF" {
				break
			}
			return nil, err
		}
		if pkg.Standard {
			continue
		}
		if pkg.Error != nil && pkg.Error.Err != "" {
			return nil, fmt.Errorf("package %s: %s", pkg.ImportPath, pkg.Error.Err)
		}
		pkgs = append(pkgs, pkg)
	}
	return pkgs, nil
}

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(1)
}
