// Command boundaries measures the architecture boundaries ADR 0001 declares and
// refuses the ones that grow.
//
// # Why it reads the type checker rather than the source text
//
// stokaro/ptah#1344 asks for executable invariants and rules out searching for
// spellings: "Do not grep for string concatenation, dialect comparisons, helper
// names, or specific type spellings. Those checks are bypassable and produce
// false positives."
//
// That is not a stylistic preference, and the cost was paid before this
// existed. Counting one of these rules by searching for a type spelling
// answered wrongly twice -- five files, then eight sites -- because a doc
// comment showing a caller how to build a schema looks exactly like a caller
// building one. The true figure was four. So every rule here is answered from
// the import graph and the type checker: an import edge is an edge the compiler
// resolved, and a construction site is a composite literal whose type the type
// checker says is the one named.
//
// # Shrink-only
//
// A rule can land while the tree still violates it, as
// shared-packages-name-dialects does. A gate demanding zero on arrival would be
// red from the commit that added it, and a red gate teaches a reader to skip
// it. So the recorded counts may fall and may never rise, which is the
// baseline discipline #1344 asks for and ADR 0001 stage 0 schedules.
//
// A fall also fails, which reads odd until the alternative is written down: a
// ceiling nobody lowers is not a ratchet, and leaving the old number recorded
// would let the debt return to it with the gate green the whole way. The
// refusal names the command that records the improvement.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"

	"golang.org/x/tools/go/packages"
)

// modulePath is the import path every package in this module shares.
const modulePath = "ptah.run"

// baselineName is the checked-in record of what each rule currently permits.
const baselineName = "docs/architecture_boundaries.json"

// rule is one forbidden dependency direction from ADR 0001 section 3.2.
//
// Rules inspect resolved imports. A rule can select packages by their
// import paths. For example, renderer-imports-comparator checks packages
// under engine/builtin and any package with "renderer" in its path.
type rule struct {
	ID      string
	Summary string
	// perPackage records the rule's count per package as well as in total, so
	// debt moving from one package to another is a change the gate sees.
	perPackage bool
	// violations answers the rule for one loaded package, returning a finding
	// per offence.
	violations func(pkg *packages.Package) []finding
}

// finding is one recorded offence: which package, and what it did.
type finding struct {
	Package string `json:"package"`
	Detail  string `json:"detail"`
	// Position is where the type checker found it. It is reported for a human
	// and deliberately NOT part of the baseline comparison, so moving a line
	// does not read as new debt.
	Position string `json:"position,omitempty"`
}

// ruleReport is a rule's measured state.
type ruleReport struct {
	Rule    string `json:"rule"`
	Summary string `json:"summary"`
	Count   int    `json:"count"`
	// Packages is the count per package of a per-package rule, and nil for
	// any other.
	Packages map[string]int `json:"packages,omitempty"`
	Findings []finding      `json:"findings"`
}

// baseline is the checked-in permitted state.
type baseline struct {
	// Comment is for whoever opens the file rather than for the program.
	Comment string         `json:"comment"`
	Rules   map[string]int `json:"rules"`
	// Packages is the permitted count of each package, for the rules that
	// record one. A package absent from a rule's map is permitted none.
	Packages map[string]map[string]int `json:"packages,omitempty"`
}

func main() {
	update := flag.Bool("update", false, "rewrite the baseline from the current tree")
	jsonOut := flag.Bool("json", false, "print the measured report as JSON")
	flag.Parse()

	root, err := repoRoot()
	fail(err)
	reports, err := measure(root)
	fail(err)

	if *jsonOut {
		out, err := json.MarshalIndent(reports, "", "  ")
		fail(err)
		fmt.Println(string(out))
		return
	}
	if *update {
		fail(writeBaseline(root, reports))
		fmt.Printf("boundaries: baseline updated (%s)\n", summarize(reports))
		return
	}
	fail(check(root, reports))
	fmt.Printf("boundaries: OK (%s)\n", summarize(reports))
}

func fail(err error) {
	if err == nil {
		return
	}
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}

func summarize(reports []ruleReport) string {
	parts := make([]string, 0, len(reports))
	for _, report := range reports {
		parts = append(parts, fmt.Sprintf("%s=%d", report.Rule, report.Count))
	}
	return strings.Join(parts, " ")
}

// corpus is what a rule may need beyond the one package it answers for.
type corpus struct {
	// identity is what names a dialect.
	identity dialectIdentity
	// shared is the module-relative path of every package in the shared set.
	shared map[string]bool
}

// rules preserve the pipeline directions and isolate public provider contracts.
func rules(c corpus) []rule {
	return []rule{
		{
			ID:      "model-imports-pipeline",
			Summary: "the canonical model (core/) must not import comparison, planning or conversion",
			violations: func(pkg *packages.Package) []finding {
				// internal/sqlschema is named here beside internal/convert/
				// deliberately. It is the package internal/convert/toschema
				// was renamed to (stokaro/ptah#2725), and the edge
				// core/schemasource -> it is the same dependency under either
				// name. Leaving it out would drop this count from 2 to 1 for
				// no reason but a rename, which is the ratchet reporting an
				// improvement that did not happen.
				return importEdges(pkg, under("core/"), anyUnder(
					"internal/planner/", "migration/schemadiff", "internal/convert/",
					"internal/sqlschema", "internal/modelast"))
			},
		},
		{
			ID:         "pipeline-builds-source-description",
			Summary:    "a planner or comparator must not construct a source schema description",
			violations: constructsSourceDescription,
		},
		{
			ID:      "pipeline-imports-execution",
			Summary: "planning must not import versioned execution",
			violations: func(pkg *packages.Package) []finding {
				return importEdges(pkg,
					anyUnder("internal/planner/", "migration/planner", "migration/schemadiff"),
					under("migration/migrator"))
			},
		},
		{
			ID:      "renderer-imports-comparator",
			Summary: "a renderer must not link a comparator",
			violations: func(pkg *packages.Package) []finding {
				self := relative(pkg.PkgPath)
				if self == "" || !contains("renderer")(self) && !under("engine/builtin")(self) {
					return nil
				}
				return linkFindings(pkg, contains("schemadiff"))
			},
		},
		{
			ID:         "provider-contracts-import-implementation",
			Summary:    "public provider contracts must not link concrete features, database implementations, or external modules",
			violations: providerContractImports,
		},
		{
			ID:         "renderer-consumers-import-builtins",
			Summary:    "selected rendering consumers must not link built-in rendering factories",
			violations: rendererConsumerImports,
		},
		{
			ID:         "neutral-packages-link-owners",
			Summary:    "models, contracts, the runtime, orchestration and Go export must not link a concrete dialect, feature or built-in owner",
			violations: neutralOwnerLinks,
		},
		{
			ID:         "sql-reader-links-owners",
			Summary:    "the shared SQL reader must not link a concrete dialect, feature or built-in owner",
			violations: sqlReaderOwnerLinks,
		},
		{
			ID:         "shared-imports-atlas-cli",
			Summary:    "native and shared packages must not import the Atlas CLI",
			violations: atlasCLIImports,
		},
		{
			ID:         "native-programs-link-atlas-table",
			Summary:    "the native programs must not link the Atlas check table, internal/atlascodes",
			violations: nativeAtlasTableLinks,
		},
		{
			ID:         "connectors-link-devclean",
			Summary:    "a database connector must not link the disposable-database cleanup and replay guards, internal/devclean and the packages under it",
			violations: connectorDevcleanLinks,
		},
		{
			ID:         dialectNameRule,
			Summary:    "shared packages must not name a dialect, so that a new engine needs no edit to shared code",
			perPackage: true,
			violations: func(pkg *packages.Package) []finding {
				self := relative(pkg.PkgPath)
				if !c.shared[self] {
					return nil
				}
				return dialectNameFindings(pkg, self, c.identity)
			},
		},
	}
}

// under matches a package by import-path prefix, relative to the module.
func under(prefix string) func(string) bool {
	return func(rel string) bool { return strings.HasPrefix(rel, prefix) }
}

func contains(fragment string) func(string) bool {
	return func(rel string) bool { return strings.Contains(rel, fragment) }
}

func anyUnder(prefixes ...string) func(string) bool {
	return func(rel string) bool {
		return slices.ContainsFunc(prefixes, func(prefix string) bool {
			return strings.HasPrefix(rel, prefix)
		})
	}
}

// importEdges reports each import of pkg that crosses a forbidden direction.
//
// It reads pkg.Imports, which the loader filled from the compiler's own
// resolution, so an edge here is an edge that exists.
func importEdges(pkg *packages.Package, from, to func(string) bool) []finding {
	self := relative(pkg.PkgPath)
	if self == "" || !from(self) {
		return nil
	}
	found := make([]finding, 0)
	for path := range pkg.Imports {
		target := relative(path)
		if target == "" || !to(target) {
			continue
		}
		found = append(found, finding{Package: self, Detail: "imports " + target})
	}
	return found
}

// constructsSourceDescription reports composite literals of a source-schema
// description type inside a planning or comparison package.
//
// The type is resolved by the type checker, so a doc comment showing a caller
// how to build one is not a finding, and a local alias of the same type is.
func constructsSourceDescription(pkg *packages.Package) []finding {
	self := relative(pkg.PkgPath)
	if self == "" || !anyUnder("internal/planner/", "migration/planner", "migration/schemadiff")(self) {
		return nil
	}
	found := make([]finding, 0)
	for _, file := range pkg.Syntax {
		ast.Inspect(file, func(node ast.Node) bool {
			literal, ok := node.(*ast.CompositeLit)
			if !ok {
				return true
			}
			typ := pkg.TypesInfo.TypeOf(literal)
			if typ == nil || !isSourceDescription(typ) {
				return true
			}
			found = append(found, finding{
				Package:  self,
				Detail:   "constructs " + shortType(typ),
				Position: pkg.Fset.Position(literal.Pos()).String(),
			})
			return true
		})
	}
	return found
}

// sourceDescriptionTypes are the types that describe a schema as a SOURCE
// wrote it, which a pipeline stage should receive rather than build.
var sourceDescriptionTypes = []string{
	modulePath + "/core/schemamodel.Database",
	modulePath + "/catalog.Database",
}

func isSourceDescription(typ types.Type) bool {
	named := constructedType(typ)
	if named == nil {
		return false
	}
	object := named.Obj()
	if object == nil || object.Pkg() == nil {
		return false
	}
	return slices.Contains(sourceDescriptionTypes, object.Pkg().Path()+"."+object.Name())
}

// constructedType is the named type a composite literal builds, or nil.
//
// A type written through an alias is recorded as the alias. An element of a slice
// of pointers, such as the inner literal of []*T{{}}, is recorded as the pointer
// although it builds a T.
func constructedType(typ types.Type) *types.Named {
	typ = types.Unalias(typ)
	if pointer, ok := typ.(*types.Pointer); ok {
		typ = types.Unalias(pointer.Elem())
	}
	named, _ := typ.(*types.Named)
	return named
}

func shortType(typ types.Type) string {
	named := constructedType(typ)
	if named == nil {
		return typ.String()
	}
	return relative(named.Obj().Pkg().Path()) + "." + named.Obj().Name()
}

// relative strips the module prefix, and reports the empty string for a package
// outside this module so a dependency can never be counted as local debt.
func relative(path string) string {
	if path == modulePath {
		return "."
	}
	if !strings.HasPrefix(path, modulePath+"/") {
		return ""
	}
	return strings.TrimPrefix(path, modulePath+"/")
}

// measure answers each rule over both build contours of the module: the
// default build, and the build with every opt-in tag the tree uses, as the lint
// contours read it. A file behind a tag, such as an observability exporter, is
// in the tagged contour only, and the file it replaces under a negated tag is
// in the default one only, so neither contour alone reads every import.
//
// A finding both contours report is reported once: the count of each finding
// is the larger of its two counts. Each contour reads the tracked files alone
// ([trackedOnly]).
func measure(root string) ([]ruleReport, error) {
	declarations, err := newDeclarationFiles(root)
	if err != nil {
		return nil, err
	}
	tags, err := optInTags(root)
	if err != nil {
		return nil, err
	}
	hidden, err := trackedOnly(root)
	if err != nil {
		return nil, err
	}
	defer hidden.remove()
	var reports []ruleReport
	for _, contour := range []struct {
		name  string
		flags []string
	}{
		{name: "the default build", flags: nil},
		{name: "the build tagged " + tags, flags: []string{"-tags=" + tags}},
	} {
		flags := contour.flags
		if hidden.flag != "" {
			flags = append(slices.Clone(flags), hidden.flag)
		}
		measured, err := measureContour(root, declarations, flags)
		if err != nil && hidden.flag != "" {
			return nil, fmt.Errorf("%s: %w%s", contour.name, err, untrackedHint(hidden.untracked))
		}
		if err != nil {
			return nil, fmt.Errorf("%s: %w", contour.name, err)
		}
		reports = mergeReports(reports, measured)
	}
	return reports, nil
}

// optInTags runs scripts/list-build-tags.sh, which discovers the opt-in build
// tags of the tracked files, and refuses an empty list: the tagged contour
// would then be the default one again, and a rule could not see a tagged file
// while the gate stayed green.
func optInTags(root string) (string, error) {
	command := exec.Command("bash", "scripts/list-build-tags.sh", "--joined")
	command.Dir = root
	var stderr bytes.Buffer
	command.Stderr = &stderr
	out, err := command.Output()
	if err != nil {
		return "", fmt.Errorf("scripts/list-build-tags.sh: %w: %s", err, strings.TrimSpace(stderr.String()))
	}
	tags := strings.TrimSpace(string(out))
	if tags == "" {
		return "", fmt.Errorf("scripts/list-build-tags.sh listed no build tag, so no contour reads a tagged file")
	}
	return tags, nil
}

// mergeReports joins the reports of two contours rule by rule. A finding
// counts as often as the contour that reports it more often does, so an
// import both contours compile is one finding and a tagged file's import is
// one more.
func mergeReports(first, second []ruleReport) []ruleReport {
	if first == nil {
		return second
	}
	merged := make([]ruleReport, 0, len(first))
	for index, report := range first {
		counts := make(map[finding]int)
		for _, item := range report.Findings {
			counts[item]++
		}
		extra := make(map[finding]int)
		for _, item := range second[index].Findings {
			extra[item]++
		}
		found := slices.Clone(report.Findings)
		for item, count := range extra {
			for range count - counts[item] {
				found = append(found, item)
			}
		}
		next := newReport(report.Rule, report.Summary, found)
		if report.Packages != nil {
			next = next.byPackage()
		}
		merged = append(merged, next)
	}
	return merged
}

// newReport sorts found and counts it.
func newReport(id, summary string, found []finding) ruleReport {
	sort.Slice(found, func(i, j int) bool {
		if found[i].Package != found[j].Package {
			return found[i].Package < found[j].Package
		}
		if found[i].Detail != found[j].Detail {
			return found[i].Detail < found[j].Detail
		}
		return found[i].Position < found[j].Position
	})
	return ruleReport{Rule: id, Summary: summary, Count: len(found), Findings: found}
}

// byPackage returns the report with its findings counted package by package,
// as a per-package rule records them.
func (r ruleReport) byPackage() ruleReport {
	r.Packages = make(map[string]int)
	for _, item := range r.Findings {
		r.Packages[item.Package]++
	}
	return r
}

// measureContour loads every package of the module under flags and answers
// each rule.
func measureContour(root string, declarations *declarationFiles, flags []string) ([]ruleReport, error) {
	config := &packages.Config{
		Mode: packages.NeedName | packages.NeedImports | packages.NeedDeps |
			packages.NeedSyntax | packages.NeedTypes | packages.NeedTypesInfo | packages.NeedModule,
		Dir: root,
		// Tests are excluded on purpose. A test may legitimately build a source
		// description to feed the stage under test; the rule is about what the
		// production path does.
		Tests:      false,
		BuildFlags: flags,
		ParseFile:  declarations.parse,
	}
	loaded, err := packages.Load(config, "./...")
	if err != nil {
		return nil, fmt.Errorf("load packages: %w", err)
	}
	if declarations.printErrors(loaded) > 0 {
		return nil, fmt.Errorf("packages failed to load")
	}
	for _, pkg := range loaded {
		if declarations.stripped(pkg) {
			return nil, fmt.Errorf("package %s was parsed without its function bodies, which the rules read: a file of it lies under GOROOT or GOMODCACHE", pkg.PkgPath)
		}
	}

	if err := checkScanFloor(loaded); err != nil {
		return nil, err
	}
	for _, required := range slices.Concat(providerContractRoots, rendererConsumerRoots, requiredNeutralPackages, sqlReaderRoots, nativeProgramRoots, []string{atlasCheckTable}) {
		if !slices.ContainsFunc(loaded, func(pkg *packages.Package) bool { return relative(pkg.PkgPath) == required }) {
			return nil, fmt.Errorf("architecture root %q was not loaded", required)
		}
	}

	shared, err := sharedCorpus(root, loaded)
	if err != nil {
		return nil, err
	}

	all := rules(shared)
	reports := make([]ruleReport, 0, len(all))
	for _, r := range all {
		found := make([]finding, 0)
		for _, pkg := range loaded {
			found = append(found, r.violations(pkg)...)
		}
		report := newReport(r.ID, r.Summary, found)
		if r.perPackage {
			report = report.byPackage()
		}
		reports = append(reports, report)
	}
	return reports, nil
}

// sharedCorpus derives dialect identity and the shared package set, and
// refuses a set too small to mean anything.
func sharedCorpus(root string, loaded []*packages.Package) (corpus, error) {
	identity, err := deriveDialectIdentity(loaded)
	if err != nil {
		return corpus{}, err
	}
	tracked, err := trackedPackageDirs(root)
	if err != nil {
		return corpus{}, err
	}
	shared := sharedPackageSet(loaded, tracked, identity.spellings)
	if len(shared) < dialectNameFloor {
		return corpus{}, fmt.Errorf("rule %q measures %d shared packages, below its floor of %d",
			dialectNameRule, len(shared), dialectNameFloor)
	}
	for _, required := range requiredDialectNamePackages {
		if !shared[required] {
			return corpus{}, fmt.Errorf("rule %q does not measure %q, which it must", dialectNameRule, required)
		}
	}
	return corpus{identity: identity, shared: shared}, nil
}

func repoRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("no go.mod above the working directory")
		}
		dir = parent
	}
}

func readBaseline(root string) (baseline, error) {
	data, err := os.ReadFile(filepath.Join(root, baselineName))
	if err != nil {
		return baseline{}, fmt.Errorf("read %s: %w", baselineName, err)
	}
	var recorded baseline
	if err := json.Unmarshal(data, &recorded); err != nil {
		return baseline{}, fmt.Errorf("parse %s: %w", baselineName, err)
	}
	return recorded, nil
}

func writeBaseline(root string, reports []ruleReport) error {
	recorded := baseline{
		Comment: "Recorded architecture-boundary debt (stokaro/ptah#1344, ADR 0001 section 8 stage 0). " +
			"A count may fall and may never rise, and a rule with package counts is compared package by package. " +
			"Known false positives: shared-packages-name-dialects counts a string that equals a dialect spelling " +
			"and names something else, since the type checker cannot tell them apart: " +
			"Liquibase's database short names (internal/liquibaserun). " +
			"Regenerate with: go run ./internal/cmd/boundaries -update",
		Rules: make(map[string]int),
	}
	for _, report := range reports {
		recorded.Rules[report.Rule] = report.Count
		if report.Packages != nil {
			if recorded.Packages == nil {
				recorded.Packages = make(map[string]map[string]int)
			}
			recorded.Packages[report.Rule] = report.Packages
		}
	}
	data, err := json.MarshalIndent(recorded, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(root, baselineName), append(data, '\n'), 0o600)
}

// check refuses a rule that grew, and a baseline that no longer describes the
// rule set.
func check(root string, reports []ruleReport) error {
	recorded, err := readBaseline(root)
	if err != nil {
		return err
	}
	problems := make([]string, 0)
	for _, report := range reports {
		permitted, known := recorded.Rules[report.Rule]
		if !known {
			problems = append(problems, fmt.Sprintf(
				"rule %q has no recorded baseline; add it with -update after deciding it is acceptable",
				report.Rule))
			continue
		}
		if report.Packages != nil {
			problems = append(problems, checkPackages(report, permitted, recorded.Packages[report.Rule])...)
			continue
		}
		if report.Count > permitted {
			problems = append(problems, fmt.Sprintf(
				"rule %q grew from %d to %d -- %s\n%s",
				report.Rule, permitted, report.Count, report.Summary, indent(report.Findings)))
			continue
		}
		// A shrink is the good outcome and still fails, because a ceiling that
		// never tightens is not a ratchet: leaving the higher number recorded
		// would let the debt come back to it unnoticed. The fix is one command
		// and the message says which.
		if report.Count < permitted {
			problems = append(problems, fmt.Sprintf(
				"rule %q fell from %d to %d -- record it so it cannot come back: "+
					"go run ./internal/cmd/boundaries -update",
				report.Rule, permitted, report.Count))
		}
	}
	for name := range recorded.Rules {
		if !slices.ContainsFunc(reports, func(r ruleReport) bool { return r.Rule == name }) {
			problems = append(problems, fmt.Sprintf(
				"baseline records rule %q, which no longer exists; remove it with -update", name))
		}
	}
	if len(problems) == 0 {
		return nil
	}
	return fmt.Errorf("boundaries: %s\n\na count may fall and may never rise (stokaro/ptah#1344)",
		strings.Join(problems, "\n"))
}

// checkPackages compares a per-package rule package by package. Debt that
// moves between packages changes no total, and is still a change: the package
// it left must record the fall and the one it reached is refused.
func checkPackages(report ruleReport, permittedTotal int, permitted map[string]int) []string {
	problems := make([]string, 0)
	sum := 0
	for _, count := range permitted {
		sum += count
	}
	if sum != permittedTotal {
		problems = append(problems, fmt.Sprintf(
			"rule %q records a total of %d and package counts that sum to %d; regenerate with -update",
			report.Rule, permittedTotal, sum))
	}
	names := slices.Sorted(maps.Keys(permitted))
	for name := range maps.Keys(report.Packages) {
		if _, recorded := permitted[name]; !recorded {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	for _, name := range names {
		measured, allowed := report.Packages[name], permitted[name]
		switch {
		case measured > allowed:
			problems = append(problems, fmt.Sprintf(
				"rule %q grew in %s from %d to %d -- %s\n%s",
				report.Rule, name, allowed, measured, report.Summary,
				indentPositions(slices.DeleteFunc(slices.Clone(report.Findings), func(item finding) bool {
					return item.Package != name
				}))))
		case measured < allowed:
			problems = append(problems, fmt.Sprintf(
				"rule %q fell in %s from %d to %d -- record it so it cannot come back: "+
					"go run ./internal/cmd/boundaries -update",
				report.Rule, name, allowed, measured))
		}
	}
	return problems
}

func indentPositions(found []finding) string {
	lines := make([]string, 0, len(found))
	for _, item := range found {
		lines = append(lines, "    "+item.Position+" "+item.Detail)
	}
	return strings.Join(lines, "\n")
}

func indent(found []finding) string {
	lines := make([]string, 0, len(found))
	for _, item := range found {
		lines = append(lines, "    "+item.Package+" "+item.Detail)
	}
	return strings.Join(lines, "\n")
}

// declarationFiles parses the files under GOROOT and GOMODCACHE without their
// function bodies.
//
// The rules read the syntax and types of the module's own packages only. Every
// other package is type-checked so that the module's packages can be, and that
// takes its declarations and never its function bodies. Skipping the bodies
// takes about 40 percent off the CPU time of a run.
//
// The choice is made by the directory a file lies in, and a file anywhere else
// is parsed as packages.Load parses it by default. A package of the module
// can have compiled files outside the module's directory, in the build cache,
// when it uses cgo or the build covers it (-cover), and those keep their
// bodies. measure refuses a package of the module that lost any.
type declarationFiles struct {
	trees []string
	mu    sync.Mutex
	files map[string]bool
}

// newDeclarationFiles asks the go command for GOROOT and GOMODCACHE, as the
// loader sees them from root.
func newDeclarationFiles(root string) (*declarationFiles, error) {
	command := exec.Command("go", "env", "GOROOT", "GOMODCACHE")
	command.Dir = root
	var stderr bytes.Buffer
	command.Stderr = &stderr
	out, err := command.Output()
	if err != nil {
		return nil, fmt.Errorf("go env: %w: %s", err, strings.TrimSpace(stderr.String()))
	}
	trees := make([]string, 0, 2)
	for line := range strings.Lines(string(out)) {
		if dir := strings.TrimSpace(line); dir != "" {
			trees = append(trees, filepath.Clean(dir)+string(filepath.Separator))
		}
	}
	if len(trees) != 2 {
		return nil, fmt.Errorf("go env printed %d of the directories GOROOT and GOMODCACHE", len(trees))
	}
	return &declarationFiles{trees: trees, files: make(map[string]bool)}, nil
}

// parse is the packages.Config ParseFile hook.
func (d *declarationFiles) parse(fset *token.FileSet, filename string, src []byte) (*ast.File, error) {
	if !slices.ContainsFunc(d.trees, func(tree string) bool { return strings.HasPrefix(filename, tree) }) {
		return parser.ParseFile(fset, filename, src, parser.AllErrors|parser.ParseComments)
	}
	file, err := parser.ParseFile(fset, filename, src, parser.AllErrors|parser.SkipObjectResolution)
	if file == nil {
		return file, err
	}
	for _, decl := range file.Decls {
		if function, ok := decl.(*ast.FuncDecl); ok {
			function.Body = nil
		}
	}
	d.mu.Lock()
	d.files[filename] = true
	d.mu.Unlock()
	return file, err
}

// printErrors prints and counts the load errors as packages.PrintErrors does,
// except the type errors of a package outside the module. Removing function
// bodies causes such errors by itself: an import that only a body uses is
// unused, and an init or generic function has no body. A package outside the
// module compiles wherever the module does, so it has no type error of its own
// to report. Its list and parse errors still count, and so does every error of
// a package of the module.
func (d *declarationFiles) printErrors(loaded []*packages.Package) int {
	roots := make(map[*packages.Package]bool, len(loaded))
	for _, pkg := range loaded {
		roots[pkg] = true
	}
	modules := make(map[*packages.Module]bool)
	count := 0
	for pkg := range packages.Postorder(loaded) {
		for _, loadErr := range pkg.Errors {
			if loadErr.Kind == packages.TypeError && !roots[pkg] {
				continue
			}
			fmt.Fprintln(os.Stderr, loadErr)
			count++
		}
		if module := pkg.Module; module != nil && module.Error != nil && !modules[module] {
			modules[module] = true
			fmt.Fprintln(os.Stderr, module.Error.Err)
			count++
		}
	}
	return count
}

// stripped reports whether any file of pkg was parsed without its function
// bodies.
func (d *declarationFiles) stripped(pkg *packages.Package) bool {
	return slices.ContainsFunc(pkg.Syntax, func(file *ast.File) bool {
		return d.files[pkg.Fset.File(file.FileStart).Name()]
	})
}
