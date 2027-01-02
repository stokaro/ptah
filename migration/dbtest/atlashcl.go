package dbtest

import (
	"fmt"
	"sort"
	"strings"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/zclconf/go-cty/cty"

	"ptah.run/internal/atlashcl"
)

// AtlasTestKind selects which family of Atlas `.test.hcl` cases to load.
//
// Atlas labels every case with its kind, `test "schema" "name"` or
// `test "migrate" "name"`, and the two are not interchangeable: a migrate case
// drives the migration directory to a version, which is meaningless in a schema
// test run and would execute migrations the caller did not ask for. Loading is
// therefore always scoped to one kind rather than returning whatever the file
// happens to contain.
type AtlasTestKind string

const (
	// AtlasTestKindSchema selects `test "schema" "..."` cases.
	AtlasTestKindSchema AtlasTestKind = "schema"
	// AtlasTestKindMigrate selects `test "migrate" "..."` cases.
	AtlasTestKindMigrate AtlasTestKind = "migrate"
	// AtlasTestKindPlan selects `test "plan" "..."` cases, which establish a
	// starting state, apply a saved plan file, and assert what it did
	// (stokaro/ptah#1211).
	AtlasTestKindPlan AtlasTestKind = "plan"
	// AtlasTestKindScript selects cases that run scripts on the dev database.
	AtlasTestKindScript AtlasTestKind = "script"
)

// ParseAtlasTestCases parses an Atlas-format `.test.hcl` document and returns
// the cases of the requested kind, translated to the native [Case] shape.
//
// The Atlas shape is a sequence of labelled `test` blocks whose bodies are
// ordered steps:
//
//	test "schema" "users_insert_select" {
//	  exec {
//	    sql = "INSERT INTO users (id, name) VALUES (1, 'ada')"
//	  }
//	  exec {
//	    sql    = "SELECT name FROM users WHERE id = 1"
//	    output = "ada"
//	  }
//	}
//
// Step order is significant and is preserved: an `exec` that seeds a row must
// run before the `exec` that reads it back. hclsyntax reports blocks in source
// order, so the translation walks Body.Blocks directly rather than using a
// schema-driven decode, which groups blocks by type and would silently reorder
// interleaved steps.
//
// The `output` attribute turns an `exec` into an assertion rather than a bare
// statement, because that is what it means in Atlas: the statement runs and its
// first result is compared. An `exec` without `output` is a plain statement.
func ParseAtlasTestCases(
	data []byte,
	filename string,
	kind AtlasTestKind,
	options ...AtlasTestOption,
) ([]Case, error) {
	file, diags := hclsyntax.ParseConfig(data, filename, hcl.Pos{Line: 1, Column: 1})
	if diags.HasErrors() {
		return nil, fmt.Errorf("parse %s: %s", filename, diags.Error())
	}
	body, ok := file.Body.(*hclsyntax.Body)
	if !ok {
		return nil, fmt.Errorf("parse %s: unexpected body type %T", filename, file.Body)
	}

	evalOptions := atlasEvalOptions{}
	for _, option := range options {
		option(&evalOptions)
	}
	supplied, err := atlashcl.ParseVarOverrides(evalOptions.vars)
	if err != nil {
		return nil, err
	}
	variables, err := atlasVariables(body, filename, supplied)
	if err != nil {
		return nil, err
	}
	fileScope, err := atlasReadFileScope(body, data, atlasScope{
		filename: filename, ctx: atlasFileContext(variables, evalOptions),
	}, evalOptions.dir)
	if err != nil {
		return nil, err
	}

	var cases []Case
	for _, block := range body.Blocks {
		if block.Type == "variable" || block.Type == "expect" || block.Type == "dataset" {
			continue
		}
		if block.Type != "test" {
			return nil, fmt.Errorf("%s:%d: unsupported block %q: only `test`, `variable`, `dataset` and `expect` blocks are supported",
				filename, block.TypeRange.Start.Line, block.Type)
		}
		if len(block.Labels) != 2 {
			return nil, fmt.Errorf("%s:%d: `test` needs exactly two labels (kind and name), got %d",
				filename, block.TypeRange.Start.Line, len(block.Labels))
		}
		blockKind, name := AtlasTestKind(block.Labels[0]), block.Labels[1]
		switch blockKind {
		case AtlasTestKindSchema, AtlasTestKindMigrate, AtlasTestKindPlan, AtlasTestKindScript:
		default:
			return nil, fmt.Errorf("%s:%d: unsupported test kind %q: want %q, %q or %q",
				filename, block.TypeRange.Start.Line, blockKind,
				AtlasTestKindSchema, AtlasTestKindMigrate, AtlasTestKindPlan)
		}
		// Check before filtering and expansion. An empty for_each must not
		// hide a check no step can run.
		for _, step := range block.Body.Blocks {
			if err := atlasCheckNested(step, blockKind, filename); err != nil {
				return nil, err
			}
		}
		if blockKind != kind {
			// Its NAMES are still checked. A malformed document is malformed
			// whichever verb reads it, and skipping the block outright meant a
			// misspelled `paralel` or an invented step block in a
			// `test "migrate"` case loaded clean under `schema test`, exit 0,
			// green report -- so the author saw success from one verb and the
			// refusal only from the other, or never.
			//
			// Names only: its expressions are not evaluated, because a case
			// this run does not execute must not fail the run for a value it
			// alone needs.
			if err := atlasCheckCaseNames(block, blockKind, filename); err != nil {
				return nil, err
			}
			continue
		}

		expanded, err := atlasExpandCase(block, name, blockKind, atlasCaseContext{
			variables: variables,
			options:   evalOptions,
			file:      fileScope,
		})
		if err != nil {
			return nil, err
		}
		cases = append(cases, expanded...)
	}

	if err := validateCases(cases); err != nil {
		return nil, err
	}
	return cases, nil
}

// atlasTestSteps translates one `test` block body into ordered native steps.
func atlasTestSteps(block *hclsyntax.Block, scope atlasScope, kind AtlasTestKind) (*atlasCaseBody, error) {
	// Every attribute is examined, never counted. Comparing the count against
	// the size of the allowed set was correct only while nothing was allowed:
	// once `for_each`, `skip` and `parallel` joined it, a body carrying fewer
	// attributes than that never reached the loop at all, so a misspelled
	// `paralel = true` was accepted and ignored and the case ran serially
	// without saying so.
	names := make([]string, 0, len(block.Body.Attributes))
	for attrName := range block.Body.Attributes {
		if atlasCaseAttributes[attrName] {
			continue
		}
		names = append(names, attrName)
	}
	if len(names) > 0 {
		sort.Strings(names)
		return nil, fmt.Errorf("%s:%d: `test` takes step blocks and %v, not %v",
			scope.filename, block.TypeRange.Start.Line, atlasCaseAttributeNames(), names)
	}

	steps := make([]Step, 0, len(block.Body.Blocks))
	var cleanup []Step
	for _, step := range block.Body.Blocks {
		translated, err := atlasTestStep(step, scope, kind)
		if err != nil {
			return nil, err
		}
		if step.Type == "cleanup" {
			cleanup = append(cleanup, translated)
			continue
		}
		steps = append(steps, translated)
	}
	return &atlasCaseBody{steps: steps, cleanup: cleanup}, nil
}

// atlasCaseBody separates the steps a case runs from the steps it runs
// afterwards. They are collected in one walk because their order relative to
// each other is not meaningful -- cleanup runs after the body wherever it was
// written -- while the order within each is.
type atlasCaseBody struct {
	steps   []Step
	cleanup []Step
}

func atlasRequiredString(block *hclsyntax.Block, name string, scope atlasScope) (string, error) {
	value, ok, err := atlasOptionalString(block, name, scope)
	if err != nil {
		return "", err
	}
	if !ok {
		if attr := block.Body.Attributes[name]; attr != nil {
			return "", atlasNullValue(attr, name, scope)
		}
		return "", fmt.Errorf("%s:%d: `%s` requires %s",
			scope.filename, block.TypeRange.Start.Line, block.Type, name)
	}
	return value, nil
}

// atlasNullValue refuses a null where a step needs a value.
func atlasNullValue(attr *hclsyntax.Attribute, name string, scope atlasScope) error {
	return fmt.Errorf("%s:%d: %s must not be null", scope.filename, attr.NameRange.Start.Line, name)
}

// atlasOptionalString reads an optional string attribute and reports whether
// it is set. A null leaves it unset, whatever type the null has: HCL gives a
// null in a conditional the type of the other branch.
func atlasOptionalString(block *hclsyntax.Block, name string, scope atlasScope) (string, bool, error) {
	attr, ok := block.Body.Attributes[name]
	if !ok {
		return "", false, nil
	}
	value, diags := attr.Expr.Value(scope.ctx)
	if diags.HasErrors() {
		return "", false, fmt.Errorf("%s:%d: %s: %s",
			scope.filename, attr.NameRange.Start.Line, name, diags.Error())
	}
	if value.IsNull() {
		return "", false, nil
	}
	if value.Type() != cty.String {
		return "", false, fmt.Errorf("%s:%d: %s must be a string",
			scope.filename, attr.NameRange.Start.Line, name)
	}
	return value.AsString(), true, nil
}

// atlasRejectUnknownAttrs fails on an attribute the step does not define.
//
// Unlike atlas.hcl itself, which tolerates unknown names, a test file is our own
// ingestion surface: a typo in `output` would silently downgrade an assertion to
// a bare statement, and the case would pass while checking nothing.
func atlasRejectUnknownAttrs(block *hclsyntax.Block, filename string, allowed ...string) error {
	known := make(map[string]bool, len(allowed))
	for _, name := range allowed {
		known[name] = true
	}
	var unknown []string
	for name := range block.Body.Attributes {
		if !known[name] {
			unknown = append(unknown, name)
		}
	}
	if len(unknown) == 0 {
		return nil
	}
	sort.Strings(unknown)
	return fmt.Errorf("%s:%d: `%s` does not take %v: want %v",
		filename, block.TypeRange.Start.Line, block.Type, unknown, allowed)
}

// atlasRequirePlanKind refuses a plan-only step in another kind's case.
func atlasRequirePlanKind(kind AtlasTestKind, stepType, filename string, line int) error {
	if kind == AtlasTestKindPlan || kind == AtlasTestKindScript && stepType == "schema" {
		return nil
	}
	return fmt.Errorf("%s:%d: step %q belongs to a `test %q` case, not `test %q`",
		filename, line, stepType, AtlasTestKindPlan, kind)
}

// atlasStepsFor names the steps a kind accepts, so a refusal tells the author
// what this case may contain rather than what some case may contain.
func atlasStepsFor(kind AtlasTestKind) string {
	if kind == AtlasTestKindPlan {
		return "`exec`, `catch`, `assert`, `log`, `cleanup`, `external`, `migrate`, `schema` or `apply`"
	}
	return "`exec`, `catch`, `assert`, `log`, `cleanup`, `external`, `dataset` or `migrate`"
}

// atlasTestStep translates one step block.
//
// It is separate from the loop so each step kind reads as its own small
// function rather than as another arm of one that grows every time a kind is
// added -- which is how the third kind pushed the loop past the complexity the
// linter allows (stokaro/ptah#1211).
func atlasTestStep(step *hclsyntax.Block, scope atlasScope, kind AtlasTestKind) (Step, error) {
	translated, err := atlasStepAction(step, scope, kind)
	if err != nil || !atlasProfiledSteps[step.Type] {
		return translated, err
	}
	err = atlasStepProfile(step, scope, &translated)
	return translated, err
}

// atlasStepAction translates what a step block does.
func atlasStepAction(step *hclsyntax.Block, scope atlasScope, kind AtlasTestKind) (Step, error) {
	line := step.TypeRange.Start.Line
	switch step.Type {
	case "script":
		return atlasScriptStep(step, scope)
	case "exec":
		return atlasExecStep(step, scope)
	case "catch":
		return atlasCatchStep(step, scope)
	case "assert":
		return atlasAssertStep(step, scope)
	case "log":
		return atlasLogStep(step, scope)
	case "cleanup":
		return atlasCleanupStep(step, scope)
	case "dataset":
		return atlasDatasetStep(step, scope)
	case "external":
		return atlasExternalStep(step, scope)
	case "migrate":
		return atlasMigrateStep(step, scope)
	case "schema", "apply":
		// Both belong to a plan case. Accepting them elsewhere would run a plan
		// the caller of that kind never asked for, which is the same reason
		// kinds are not interchangeable in the first place.
		if err := atlasRequirePlanKind(kind, step.Type, scope.filename, line); err != nil {
			return Step{}, err
		}
		return atlasPlanStep(step, scope)
	default:
		return Step{}, fmt.Errorf("%s:%d: unsupported step %q: want %s",
			scope.filename, line, step.Type, atlasStepsFor(kind))
	}
}

// A bare layout is a keyword only in the format attribute. Other
// expressions still evaluate in the case's own scope.
func atlasLayoutValue(step *hclsyntax.Block, scope atlasScope) (string, bool, error) {
	if attr := step.Body.Attributes["format"]; attr != nil {
		if keyword := hcl.ExprAsKeyword(attr.Expr); validResultLayout(ResultLayout(keyword)) {
			return keyword, true, nil
		}
	}
	return atlasOptionalString(step, "format", scope)
}

// atlasExecStep translates `exec`. The `output` attribute turns it into an
// assertion, because that is what it means in Atlas.
func atlasExecStep(step *hclsyntax.Block, scope atlasScope) (Step, error) {
	sql, err := atlasRequiredString(step, "sql", scope)
	if err != nil {
		return Step{}, err
	}
	output, hasOutput, err := atlasOptionalString(step, "output", scope)
	if err != nil {
		return Step{}, err
	}
	match, hasMatch, err := atlasOptionalString(step, "match", scope)
	if err != nil {
		return Step{}, err
	}
	layout, hasLayout, err := atlasLayoutValue(step, scope)
	if err != nil {
		return Step{}, err
	}
	if err := atlasRejectUnknownAttrs(step, scope.filename, "sql", "output", "match", "format", "profile"); err != nil {
		return Step{}, err
	}
	if hasLayout && !hasOutput && !hasMatch {
		// A layout decides how a result is rendered for comparison, so without
		// something to compare it against it is an instruction nothing reads.
		return Step{}, fmt.Errorf("%s:%d: `exec` takes `format` with `output` or `match`",
			scope.filename, step.TypeRange.Start.Line)
	}
	// Both would be two assertions on one statement, and silently honoring one
	// of them is how a typo in the other becomes an unchecked statement.
	if hasOutput && hasMatch {
		return Step{}, fmt.Errorf("%s:%d: `exec` takes `output` or `match`, not both",
			scope.filename, step.TypeRange.Start.Line)
	}
	var resultLayout ResultLayout
	if hasLayout {
		resolved, err := atlasResultLayout(step, layout, scope)
		if err != nil {
			return Step{}, err
		}
		resultLayout = resolved
	}
	if hasOutput {
		// An output is the whole result rather than its first value: a query
		// answering two rows where one was expected has to fail, and a scalar
		// comparison would read the first and pass.
		return Step{Assert: &Assertion{
			Query:        sql,
			ResultSet:    &output,
			ResultLayout: resultLayout,
		}}, nil
	}
	if hasMatch {
		// HCL matches the rendered result even when format is omitted.
		if !hasLayout {
			resultLayout = ResultLayoutCSV
		}
		return Step{Assert: &Assertion{Query: sql, Match: match, ResultLayout: resultLayout}}, nil
	}
	return Step{Exec: sql}, nil
}

// atlasResultLayout reads the layout an `exec` named.
//
// A value this package does not render is refused rather than folded onto the
// default. Folding read as harmless -- the default is what an author gets by
// naming nothing -- but the two cases are not the same: naming nothing is a
// choice, and naming `tabel` is a typo whose author believes they asked for the
// other layout. Measured before this refused: a case comparing against CSV
// while its `format` said `tabel` passed, and so did one saying `json`.
//
// The set is [validResultLayout] rather than a list written here, because the
// same set is what [Assertion] validation refuses. This end reports first and
// carries the source location the other cannot know.
//
// It is called only for a `format` that was written. An author who names none
// never reaches it and keeps [Assertion.ResultLayout]'s zero value, so this
// takes no parameter saying which of the two happened.
func atlasResultLayout(step *hclsyntax.Block, layout string, scope atlasScope) (ResultLayout, error) {
	if resolved := ResultLayout(layout); validResultLayout(resolved) {
		return resolved, nil
	}
	return "", fmt.Errorf("%s:%d: `exec` takes `format` %q or %q, got %q",
		scope.filename, step.TypeRange.Start.Line, ResultLayoutCSV, ResultLayoutTable, layout)
}

// atlasCatchStep translates `catch`, which expects its statement to fail.
//
// The optional `error` is a regular expression rather than a substring, so it
// reaches [Assertion.ErrorMatches] rather than the substring sibling the native
// YAML format offers. With no `error` the expectation is only that something
// failed, which is a weaker assertion and still an assertion: a statement that
// succeeds fails the case.
func atlasCatchStep(step *hclsyntax.Block, scope atlasScope) (Step, error) {
	sql, err := atlasRequiredString(step, "sql", scope)
	if err != nil {
		return Step{}, err
	}
	pattern, hasPattern, err := atlasOptionalString(step, "error", scope)
	if err != nil {
		return Step{}, err
	}
	if err := atlasRejectUnknownAttrs(step, scope.filename, "sql", "error", "profile"); err != nil {
		return Step{}, err
	}
	if hasPattern {
		return Step{Assert: &Assertion{Query: sql, ErrorMatches: pattern}}, nil
	}
	return Step{Assert: &Assertion{Query: sql, ExpectAnyError: true}}, nil
}

// atlasAssertStep translates `assert`, which runs a statement and requires its
// single value to be true.
//
// It carries SQL rather than an expression: what is asserted is the database's
// answer, so a false value is a failing test rather than a malformed case, and
// the optional message says what the author meant by the question.
func atlasAssertStep(step *hclsyntax.Block, scope atlasScope) (Step, error) {
	sql, err := atlasRequiredString(step, "sql", scope)
	if err != nil {
		return Step{}, err
	}
	message, _, err := atlasOptionalString(step, "error_message", scope)
	if err != nil {
		return Step{}, err
	}
	if err := atlasRejectUnknownAttrs(step, scope.filename, "sql", "error_message"); err != nil {
		return Step{}, err
	}
	return Step{Assert: &Assertion{Query: sql, True: true, Message: message}}, nil
}

// atlasLogStep translates `log`, which records a message where it stands.
func atlasLogStep(step *hclsyntax.Block, scope atlasScope) (Step, error) {
	message, err := atlasRequiredString(step, "message", scope)
	if err != nil {
		return Step{}, err
	}
	if err := atlasRejectUnknownAttrs(step, scope.filename, "message"); err != nil {
		return Step{}, err
	}
	return Step{Log: message}, nil
}

// atlasExternalStep translates `external`, which runs a program rather than a
// statement.
//
// `program` is a list, and that is the security property rather than a spelling
// convention: the elements become an argument vector, so nothing a test file
// writes is interpreted as shell syntax. `timeout` is deliberately not an
// attribute -- the bound belongs to the runner, and accepting one here would
// let a document raise or remove it.
func atlasExternalStep(step *hclsyntax.Block, scope atlasScope) (Step, error) {
	if err := atlasRejectUnknownAttrs(step, scope.filename, "program", "working_dir", "output", "match"); err != nil {
		return Step{}, err
	}
	program, err := atlasStringList(step, "program", scope)
	if err != nil {
		return Step{}, err
	}
	workingDir, _, err := atlasOptionalString(step, "working_dir", scope)
	if err != nil {
		return Step{}, err
	}
	output, hasOutput, err := atlasOptionalString(step, "output", scope)
	if err != nil {
		return Step{}, err
	}
	match, _, err := atlasOptionalString(step, "match", scope)
	if err != nil {
		return Step{}, err
	}
	if hasOutput && strings.TrimSpace(match) != "" {
		return Step{}, fmt.Errorf("%s:%d: `external` takes `output` or `match`, not both",
			scope.filename, step.TypeRange.Start.Line)
	}

	external := &ExternalStep{Program: program, WorkingDir: workingDir, Match: match}
	if hasOutput {
		external.Output = &output
	}
	return Step{Name: "external", External: external}, nil
}

// atlasStringList reads a required list-of-strings attribute.
//
// It is separate from the scalar reader because the failure it has to produce
// is different: a value that is a string rather than a list has to be refused
// by name, since accepting it and splitting on spaces is how an argument vector
// silently becomes a command line.
func atlasStringList(block *hclsyntax.Block, name string, scope atlasScope) ([]string, error) {
	attr, ok := block.Body.Attributes[name]
	if !ok {
		return nil, fmt.Errorf("%s:%d: `%s` requires %s",
			scope.filename, block.TypeRange.Start.Line, block.Type, name)
	}
	value, diags := attr.Expr.Value(scope.ctx)
	if diags.HasErrors() {
		return nil, fmt.Errorf("%s:%d: %s: %s", scope.filename, attr.NameRange.Start.Line, name, diags.Error())
	}
	if value.IsNull() {
		return nil, atlasNullValue(attr, name, scope)
	}
	valueType := value.Type()
	if !valueType.IsTupleType() && !valueType.IsListType() {
		return nil, fmt.Errorf("%s:%d: %s must be a list of strings, got %s",
			scope.filename, attr.NameRange.Start.Line, name, valueType.FriendlyName())
	}

	var items []string
	for i, element := range value.AsValueSlice() {
		if element.IsNull() {
			return nil, fmt.Errorf("%s:%d: %s element %d must not be null",
				scope.filename, attr.NameRange.Start.Line, name, i+1)
		}
		if element.Type() != cty.String {
			return nil, fmt.Errorf("%s:%d: every %s element must be a string, got %s",
				scope.filename, attr.NameRange.Start.Line, name, element.Type().FriendlyName())
		}
		items = append(items, element.AsString())
	}
	return items, nil
}

// atlasCleanupStep translates `cleanup`, which is a statement the case runs
// after its body rather than a step in it.
//
// It takes only `sql`: a cleanup that could assert would be a check running
// after the case reported, and a check nobody reads is worse than no check.
func atlasCleanupStep(step *hclsyntax.Block, scope atlasScope) (Step, error) {
	if err := atlasRejectUnknownAttrs(step, scope.filename, "sql"); err != nil {
		return Step{}, err
	}
	sql, err := atlasRequiredString(step, "sql", scope)
	if err != nil {
		return Step{}, err
	}
	return Step{Name: "cleanup", Exec: sql}, nil
}

// atlasMigrateStep translates `migrate`.
func atlasMigrateStep(step *hclsyntax.Block, scope atlasScope) (Step, error) {
	to, err := atlasRequiredString(step, "to", scope)
	if err != nil {
		return Step{}, err
	}
	if err := atlasRejectUnknownAttrs(step, scope.filename, "to", "profile"); err != nil {
		return Step{}, err
	}
	return Step{MigrateTo: to}, nil
}

// atlasPlanStep translates `schema` and `apply`, which differ only in what the
// url they both require names.
func atlasPlanStep(step *hclsyntax.Block, scope atlasScope) (Step, error) {
	url, err := atlasRequiredString(step, "url", scope)
	if err != nil {
		return Step{}, err
	}
	if err := atlasRejectUnknownAttrs(step, scope.filename, "url"); err != nil {
		return Step{}, err
	}
	if step.Type == "schema" {
		return Step{Name: "schema " + url, EstablishSchema: &SchemaSourceStep{URL: url}}, nil
	}
	return Step{Name: "apply " + url, ApplyPlan: &ApplyPlanStep{URL: url}}, nil
}

// atlasCheckCaseNames validates a case's attribute and step-block names without
// evaluating anything.
//
// It is what a run applies to the cases of the OTHER kinds, so a typo is
// reported by every verb that reads the file rather than only by the one that
// executes the case. The block's own kind decides which steps are allowed, not
// the kind the run asked for: a `schema` step is correct in a plan case and
// wrong in a migrate one, whichever verb happens to be reading.
func atlasCheckCaseNames(block *hclsyntax.Block, blockKind AtlasTestKind, filename string) error {
	names := make([]string, 0, len(block.Body.Attributes))
	for attrName := range block.Body.Attributes {
		if atlasCaseAttributes[attrName] {
			continue
		}
		names = append(names, attrName)
	}
	if len(names) > 0 {
		sort.Strings(names)
		return fmt.Errorf("%s:%d: `test` takes step blocks and %v, not %v",
			filename, block.TypeRange.Start.Line, atlasCaseAttributeNames(), names)
	}

	for _, step := range block.Body.Blocks {
		if !atlasStepKinds[step.Type] {
			return fmt.Errorf("%s:%d: unsupported step %q: want %s",
				filename, step.TypeRange.Start.Line, step.Type, atlasStepsFor(blockKind))
		}
		if (step.Type == "schema" || step.Type == "apply") && blockKind != AtlasTestKindPlan {
			return atlasRequirePlanKind(blockKind, step.Type, filename, step.TypeRange.Start.Line)
		}
	}
	return nil
}

// atlasStepKinds is every step block name a `test` body may hold, in any kind.
// The per-kind narrowing is applied beside it; this set answers only "is this a
// step at all", which is the question a case of another kind can be asked
// without evaluating it.
var atlasStepKinds = map[string]bool{
	"exec": true, "catch": true, "assert": true, "log": true,
	"cleanup": true, "external": true, "migrate": true,
	"schema": true, "apply": true, "script": true, "dataset": true,
}

// atlasCheckNested refuses a block a step does not take, and a request for
// profiling in a case whose kind is not profiled.
func atlasCheckNested(step *hclsyntax.Block, kind AtlasTestKind, filename string) error {
	profiled := kind == AtlasTestKindSchema || kind == AtlasTestKindMigrate
	if step.Type == "dataset" && !profiled {
		return fmt.Errorf("%s:%d: step \"dataset\" belongs to a `test \"schema\"` or `test \"migrate\"` case, not `test %q`",
			filename, step.TypeRange.Start.Line, kind)
	}
	if attr := step.Body.Attributes["profile"]; attr != nil && atlasProfiledSteps[step.Type] && !profiled {
		return fmt.Errorf("%s:%d: a `test %q` case is not profiled, and its steps do not take `profile`",
			filename, attr.NameRange.Start.Line, kind)
	}
	for _, nested := range step.Body.Blocks {
		switch {
		case nested.Type != "expect" || !atlasProfiledSteps[step.Type]:
			return fmt.Errorf("%s:%d: unsupported block %q inside %q", filename, nested.TypeRange.Start.Line, nested.Type, step.Type)
		case !profiled:
			return fmt.Errorf("%s:%d: a `test %q` case is not profiled, and its steps do not take `expect`",
				filename, nested.TypeRange.Start.Line, kind)
		}
	}
	return nil
}

func atlasRejectNested(block *hclsyntax.Block, filename string) error {
	if len(block.Body.Blocks) == 0 {
		return nil
	}
	first := block.Body.Blocks[0]
	return fmt.Errorf("%s:%d: unsupported block %q inside %q", filename, first.TypeRange.Start.Line, first.Type, block.Type)
}

// atlasReadFileScope adds the top-level blocks that cases refer to. source is the
// text body was parsed from, and dir holds the test file.
func atlasReadFileScope(body *hclsyntax.Body, source []byte, scope atlasScope, dir string) (atlasScope, error) {
	var err error
	if scope.expectations, err = atlasExpectations(body, scope); err != nil {
		return atlasScope{}, err
	}
	if scope.datasets, err = atlasDatasets(body, scope, source, dir); err != nil {
		return atlasScope{}, err
	}
	return scope, nil
}
