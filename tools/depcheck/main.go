package main

import (
	"bytes"
	"cmp"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
)

const (
	rootModule       = "github.com/dariasmyr/fts-engine/v2"
	demoModule       = "github.com/dariasmyr/fts-engine/demo"
	adapterPath      = "github.com/dariasmyr/fts-engine/integrations/llamacpp"
	benchmarksModule = "github.com/dariasmyr/fts-engine/v2/benchmarks"
	contextcheckPath = rootModule + "/internal/contextcheck"
)

type listedPackage struct {
	ImportPath   string
	Imports      []string
	TestImports  []string
	XTestImports []string
	Deps         []string
	Module       struct{ Path string }
	Error        *struct {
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
		rule:             "demo/* may import public pkg/* and demo/internal/*; internal/client may also use llama.cpp",
		hint:             "move the dependency into demo/internal/* or consume a public pkg/* package instead",
	},
	{
		ownerPrefix:      benchmarksModule,
		ownerDescription: "benchmarks/*",
		allowedPrefixes:  []string{rootModule + "/pkg/", benchmarksModule + "/internal/", benchmarksModule + "/adapters/"},
		rule:             "benchmarks/* may import public pkg/* and benchmark-owned packages; only online tools may use llama.cpp",
		hint:             "keep benchmark-only implementation inside benchmarks/internal/* or benchmarks/adapters/*",
	},
	{
		ownerPrefix:      adapterPath + "/examples/",
		ownerDescription: "llama.cpp examples",
		allowedPrefixes:  []string{rootModule + "/pkg/"},
		rule:             "llama.cpp examples may import the adapter and public pkg/*",
		hint:             "use public engine packages only",
	},
	{
		ownerPrefix:      adapterPath,
		ownerDescription: "llama.cpp adapter",
		allowedPrefixes:  []string{rootModule + "/pkg/embedding"},
		rule:             "the adapter may use only the engine embedding contract",
	},
	// Keep the root fallback last: benchmarks lives under the /v2 prefix.
	{
		ownerPrefix:      rootModule,
		ownerDescription: "core",
		allowedPrefixes:  []string{rootModule},
		rule:             "the core must not depend on other modules",
	},
}

var architectureRules = []architectureRule{
	repositoryRule(contextcheckPath),
	repositoryRule(rootModule + "/internal/fnv"),
	repositoryRule(rootModule + "/internal/binio"),
	repositoryRule(rootModule+"/internal/ordinalset", rootModule+"/pkg/vector"),
	repositoryRule(rootModule+"/internal/fsio", rootModule+"/internal/binio"),
	repositoryRule(rootModule+"/internal/sealedstate", rootModule+"/pkg/document", rootModule+"/pkg/fts"),
	repositoryRule(rootModule + "/pkg/chunk"),
	repositoryRule(rootModule + "/pkg/document"),
	repositoryRule(rootModule + "/pkg/embedding"),
	repositoryRule(adapterPath, rootModule+"/pkg/embedding"),
	repositoryRule(rootModule+"/pkg/filter", rootModule+"/internal/fnv"),
	repositoryRule(rootModule+"/pkg/fts", rootModule+"/pkg/document", rootModule+"/pkg/posting"),
	repositoryRule(
		rootModule+"/pkg/ftsbuiltin",
		rootModule+"/pkg/filter",
		rootModule+"/pkg/fts",
		rootModule+"/pkg/index/flat",
		rootModule+"/pkg/index/hamt",
		rootModule+"/pkg/index/slicedradix",
	),
	repositoryRule(rootModule+"/pkg/ftse", rootModule+"/pkg/posting"),
	repositoryRule(
		rootModule+"/pkg/fts/persistence",
		rootModule+"/internal/fsio",
		rootModule+"/internal/sealedstate",
		rootModule+"/pkg/document",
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
	repositoryRule(rootModule+"/pkg/index/flat", rootModule+"/pkg/fts", rootModule+"/pkg/posting"),
	repositoryRule(rootModule+"/pkg/index/hamt", rootModule+"/internal/fnv", rootModule+"/pkg/fts", rootModule+"/pkg/posting"),
	repositoryRule(rootModule+"/pkg/index/slicedradix", rootModule+"/pkg/fts", rootModule+"/pkg/posting"),
	repositoryRule(rootModule + "/pkg/posting"),
	repositoryRule(rootModule+"/pkg/presence", rootModule+"/pkg/posting"),
	repositoryRule(
		rootModule+"/pkg/segmentbundle",
		rootModule+"/internal/sealedstate",
		rootModule+"/pkg/document",
		rootModule+"/pkg/fts",
		rootModule+"/pkg/ftse",
		rootModule+"/pkg/posting",
	),
	{
		owner:                     rootModule + "/pkg/semantic/index",
		restrictRepositoryImports: true,
		allowedRepositoryImports: []string{
			contextcheckPath,
			rootModule + "/internal/binio",
			rootModule + "/internal/binio/record",
			rootModule + "/internal/fsio",
			rootModule + "/internal/ordinalset",
			rootModule + "/pkg/document",
			rootModule + "/pkg/chunk",
			rootModule + "/pkg/embedding",
			rootModule + "/pkg/vector",
			rootModule + "/pkg/vector/hnsw",
			rootModule + "/pkg/semantic/index/internal/currentcodec",
			rootModule + "/pkg/semantic/index/internal/manifestcodec",
			rootModule + "/pkg/semantic/index/internal/statecodec",
			rootModule + "/pkg/semantic/index/internal/storage",
		},
		rule: "semantic index domain owns the index and its durable store",
		hint: "keep encoding and service orchestration above the index",
	},
	{
		owner:                     rootModule + "/pkg/semantic/service",
		restrictRepositoryImports: true,
		allowedRepositoryImports: []string{
			rootModule + "/pkg/chunk",
			rootModule + "/pkg/embedding",
			rootModule + "/pkg/document",
			rootModule + "/pkg/semantic/index",
			rootModule + "/pkg/semantic/encoding",
			rootModule + "/pkg/vector",
		},
		rule: "semantic service may orchestrate encoding and index",
		hint: "keep generation storage and filesystem lifecycle in semantic/index",
	},
	{
		owner:                     rootModule + "/pkg/semantic/encoding",
		restrictRepositoryImports: true,
		allowedRepositoryImports: []string{
			rootModule + "/pkg/chunk",
			rootModule + "/pkg/embedding",
			rootModule + "/pkg/document",
			rootModule + "/pkg/semantic/index",
			rootModule + "/pkg/vector",
		},
		forbiddenImports: []string{
			"os", "path/filepath", "syscall",
			rootModule + "/pkg/semantic/service",
		},
		rule: "semantic encoding is an input adapter below service and persistence",
		hint: "keep orchestration in semantic/service and disk I/O in semantic/index",
	},
	wireRule(rootModule+"/internal/binio/record", nil, rootModule+"/internal/binio"),
	wireRule(rootModule+"/pkg/semantic/index/internal/currentcodec", nil, rootModule+"/internal/binio/record"),
	repositoryRule(rootModule+"/pkg/semantic/index/internal/storage",
		rootModule+"/internal/binio",
		rootModule+"/internal/fsio",
	),
	wireRule(
		rootModule+"/pkg/semantic/index/internal/statecodec",
		nil,
		contextcheckPath,
		rootModule+"/internal/binio",
		rootModule+"/internal/binio/record",
		rootModule+"/internal/ordinalset",
	),
	wireRule(
		rootModule+"/pkg/semantic/index/internal/manifestcodec",
		nil,
		rootModule+"/internal/binio",
		rootModule+"/internal/binio/record",
	),
	repositoryRule(rootModule+"/pkg/textproc", rootModule+"/pkg/fts"),
	repositoryRule(rootModule+"/pkg/vector", contextcheckPath, rootModule+"/internal/binio", rootModule+"/pkg/vector/internal/dot"),
	repositoryRule(rootModule+"/pkg/vector/internal/hnswgraph", rootModule+"/pkg/vector"),
	repositoryRule(
		rootModule+"/pkg/vector/hnsw",
		rootModule+"/internal/binio",
		rootModule+"/pkg/vector/internal/hnswgraph",
		rootModule+"/pkg/vector",
		rootModule+"/pkg/vector/hnsw/internal/graphcodec",
	),
	wireRule(
		rootModule+"/pkg/vector/hnsw/internal/graphcodec",
		[]string{rootModule + "/pkg/vector/hnsw"},
		rootModule+"/internal/binio",
		rootModule+"/pkg/vector/internal/hnswgraph",
		rootModule+"/pkg/vector",
	),
	repositoryRule(rootModule + "/pkg/vector/internal/dot"),
	repositoryRule(rootModule+"/pkg/vector/internal/dot/bench", rootModule+"/pkg/vector/internal/dot"),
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
	workspace := flag.Bool("workspace", false, "require and check all workspace modules")
	flag.Parse()
	if flag.NArg() != 0 {
		fatalf("unexpected arguments: %v", flag.Args())
	}
	rootDir, err := os.Getwd()
	if err != nil {
		fatalf("resolve working directory: %v", err)
	}

	var violations []violation

	dirs := map[string]string{".": rootModule}
	if *workspace {
		dirs["demo"] = demoModule
		dirs["benchmarks"] = benchmarksModule
		dirs["integrations/llamacpp"] = adapterPath
	}
	for moduleDir, modulePath := range dirs {
		if _, err := os.Stat(filepath.Join(rootDir, moduleDir, "go.mod")); err != nil {
			fatalf("required module %s: %v", moduleDir, err)
		}
		pkgs, err := listPackages(rootDir, moduleDir)
		if err != nil {
			fatalf("list packages for %s: %v", moduleDir, err)
		}
		if len(pkgs) == 0 {
			fatalf("no packages in %s", moduleDir)
		}
		for _, pkg := range pkgs {
			if pkg.Module.Path != modulePath {
				fatalf("%s: expected module %s, got %s", pkg.ImportPath, modulePath, pkg.Module.Path)
			}
		}
		violations = append(violations, checkImportRules(pkgs)...)
		violations = append(violations, checkArchitectureRules(pkgs, architectureRules)...)
		violations = append(violations, checkArchitectureCoverage(pkgs, architectureRules)...)
	}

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

func checkImportRules(pkgs []listedPackage) []violation {
	var violations []violation
	for _, pkg := range pkgs {
		i := slices.IndexFunc(importRules, func(r importRule) bool {
			return packageMatches(pkg.ImportPath, strings.TrimSuffix(r.ownerPrefix, "/"))
		})
		if i < 0 {
			violations = append(violations, violation{from: pkg.ImportPath, rule: "unknown repository module"})
			continue
		}
		rule := importRules[i]
		if packageMatches(pkg.ImportPath, benchmarksModule+"/cmd") && !canUseAdapter(pkg.ImportPath) {
			for _, dep := range pkg.Deps {
				if packageMatches(dep, adapterPath) {
					violations = append(violations, violation{from: pkg.ImportPath, to: dep, rule: "offline commands must not depend on llama.cpp, even transitively"})
				}
			}
		}
		for _, imp := range slices.Concat(pkg.Imports, pkg.TestImports, pkg.XTestImports) {
			if imp == pkg.ImportPath || allowedImport(pkg.ImportPath, imp, rule.allowedPrefixes) {
				continue
			}
			violations = append(violations, violation{
				from:   pkg.ImportPath,
				to:     imp,
				rule:   rule.rule,
				hint:   rule.hint,
				detail: fmt.Sprintf("%s must stay within its allowed dependency boundary", rule.ownerDescription),
			})
		}
	}
	return violations
}

func canUseAdapter(owner string) bool {
	return owner == demoModule+"/internal/client" ||
		owner == benchmarksModule+"/cmd/semantic-dataset" ||
		owner == benchmarksModule+"/cmd/semantic-live" ||
		owner == benchmarksModule+"/cmd/semantic-sweep" ||
		owner == benchmarksModule+"/internal/llamaflags" ||
		packageMatches(owner, adapterPath+"/examples")
}

func allowedImport(owner, imp string, allowedPrefixes []string) bool {
	if imp == adapterPath {
		return canUseAdapter(owner)
	}
	if packageMatches(imp, benchmarksModule) && !packageMatches(owner, benchmarksModule) {
		return false
	}
	if !repositoryImport(imp) {
		return true
	}
	for _, allowedPrefix := range allowedPrefixes {
		if packageMatches(imp, strings.TrimSuffix(allowedPrefix, "/")) {
			return true
		}
	}
	return false
}

func checkArchitectureRules(pkgs []listedPackage, rules []architectureRule) []violation {
	var violations []violation
	for _, pkg := range pkgs {
		for _, rule := range rules {
			if rule.owner != pkg.ImportPath {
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

func architectureImportAllowed(rule architectureRule, imp string) bool {
	for _, forbidden := range rule.forbiddenImports {
		if packageMatches(imp, forbidden) {
			return false
		}
	}
	if !rule.restrictRepositoryImports || !repositoryImport(imp) {
		return true
	}
	return slices.Contains(rule.allowedRepositoryImports, imp)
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
			if rule.owner == pkg.ImportPath {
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

func repositoryImport(path string) bool {
	return packageMatches(path, rootModule) || packageMatches(path, demoModule) || packageMatches(path, adapterPath)
}

func listPackages(rootDir, moduleDir string) ([]listedPackage, error) {
	cmd := exec.Command("go", "list", "-json=ImportPath,Module,Imports,TestImports,XTestImports,Deps,Error", "./...")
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
			if err == io.EOF {
				break
			}
			return nil, err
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
