// Package dbtest is a Ptah-native, declarative database test runner.
//
// It provides two entry points that share the same [Case]/[Step]/[Assertion]
// model and database isolation:
//
//   - [RunMigrationTest] applies a project's migrations to an ephemeral (or
//     explicitly throwaway) database and asserts on the result, so migration
//     behavior can be exercised in CI without a bespoke test harness.
//   - [RunSchemaTest] applies a desired schema (rendered from Go entity
//     annotations) to a fresh database once per case and then asserts on the
//     result, so a schema definition can be exercised without authoring
//     migrations.
//
// Test cases are authored either in Go using the exported
// [Case]/[Step]/[Assertion] types, or as YAML loaded with
// [ParseCases]/[LoadCases]. [FilterCases] selects cases by name using a Go
// regular expression.
//
// # YAML format
//
// A test file is a YAML document with a top-level cases: list. Each case has a
// name and an ordered list of steps. A step performs exactly one action:
//
//   - migrate_to: migrate the database to a target version. The value is a
//     non-negative integer version, the string "latest" (migrate up to the newest
//     migration), or the string "0" (roll everything back).
//   - apply_schema: apply the desired schema configured for the run.
//   - exec: run raw SQL against the database.
//   - seed: apply environment-scoped SQL seed files from a directory.
//   - dataset: load rows from local CSV files or generators, sampled and
//     masked as a manifest describes; see [DatasetStep].
//   - assert: run a query and check exactly one condition (row_count, scalar,
//     or error_contains).
//
// A migrate_to or exec step can carry a workload: statements that run on
// connections of their own while the step does; see [Workload].
//
// Example:
//
//	cases:
//	  - name: products table accepts rows
//	    steps:
//	      - name: migrate to latest
//	        migrate_to: latest
//	      - name: insert a product
//	        exec: INSERT INTO products (name) VALUES ('widget')
//	      - name: exactly one product exists
//	        assert:
//	          query: SELECT id FROM products
//	          row_count: 1
//	      - name: the product is named widget
//	        assert:
//	          query: SELECT name FROM products LIMIT 1
//	          scalar: widget
//	      - name: unknown table errors
//	        assert:
//	          query: SELECT * FROM does_not_exist
//	          error_contains: does_not_exist
//
// Case names must be unique across everything a single load returns, so a name
// repeated within one document or across two files in a directory is an error
// rather than two indistinguishable cases in the report. Surrounding whitespace
// is not significant to that comparison — `dup` and `dup ` collide — but case is,
// so `dup` and `DUP` are two different cases.
//
// # Schema tests
//
// [RunSchemaTest] reuses the same step and assertion vocabulary but applies a
// desired schema instead of migrations. A migrate_to step is invalid in a
// schema test — there are no migrations to move between — and fails with an
// explanatory detail rather than being silently skipped.
//
// # Scope
//
// The supported step kinds are migrate_to (migration tests only), apply_schema,
// exec, seed, dataset, and assert, with the row_count, scalar, and error_contains
// assertions listed above. A plan test run — [RunSchemaTest] with
// [SchemaOptions.ResolveSchema] and [SchemaOptions.ApplyPlan] wired — adds
// establish_schema and apply_plan. Reports render as text ([Report.Text]), JSON
// ([Report.JSON]), or HTML ([Report.HTML]); [Report.Render] selects by format
// name.
//
// # Database isolation
//
// In the default (ephemeral) mode — no database URL supplied — each case runs
// against its own fresh SQLite database, so state created by one case is never
// visible to another. When an explicit throwaway database URL is supplied, all
// cases share that one database and the caller is responsible for keeping them
// independent.
package dbtest

import (
	"fmt"
	"iter"
	"regexp"
	"strconv"
	"strings"

	"ptah.run/internal/dbtestfiles"
)

// Case is a single declarative migration test: a named, ordered list of steps
// executed against the test database.
type Case struct {
	// Atlas holds expressions that read the isolated case database URL.
	// The HCL loader supplies it. Other callers can leave it nil.
	Atlas *AtlasBindings `yaml:"-" json:"-"`
	Name  string         `yaml:"name"`
	Steps []Step         `yaml:"steps"`
	// Cleanup runs after the case body: after it passes, after a step fails, and
	// after the run is canceled. The steps run in REVERSE written order, so a
	// cleanup written beside the setup it undoes reads the way a deferred call
	// does, and a later cleanup cannot depend on an earlier one having already
	// run.
	//
	// An exec, assert or script step acts on the session of the case and on no
	// other. A cancellation usually ends that session. Such a step then does not
	// run, and the error of the run names it.
	//
	// A cleanup failure fails the case without displacing the body's failure:
	// both appear as steps, in the order they happened, and [CaseResult]
	// records which kind of failure occurred. A skipped case runs no cleanup,
	// because nothing was set up.
	Cleanup []Step `yaml:"cleanup"`
	// Parallel lets the case run at the same time as other parallel cases.
	//
	// It is honored only where each case gets a database of its own. A run
	// against a caller-owned database refuses it with
	// [ErrParallelNeedsIsolation] rather than sharing one connection between
	// concurrent mutating cases, which would let one case's statements decide
	// another's result.
	Parallel bool `yaml:"parallel"`
	// Skip reports the case without running any of its steps. It is neither a
	// pass nor a failure: a run that skips three cases says so, because a case
	// that quietly disappeared from a report is indistinguishable from one that
	// was never written.
	Skip bool `yaml:"skip"`
}

// allSteps yields every step the case can run, with the words a message names
// it by: "step 1" for the first step of the body and "cleanup step 1" for the
// first step of the cleanup. A check before a run reads a case through it,
// because a case keeps its steps in two lists.
func (c *Case) allSteps() iter.Seq2[string, *Step] {
	return func(yield func(string, *Step) bool) {
		for i := range c.Steps {
			if !yield(fmt.Sprintf("step %d", i+1), &c.Steps[i]) {
				return
			}
		}
		for i := range c.Cleanup {
			if !yield(fmt.Sprintf("cleanup step %d", i+1), &c.Cleanup[i]) {
				return
			}
		}
	}
}

// firstStepOfKind finds the first step of the wanted kind in the cases that
// run and returns the words that name its place in a message. A skipped case
// runs no step, so it needs nothing a step reads.
func firstStepOfKind(cases []Case, want stepKind) (place string, found bool) {
	for i := range cases {
		if cases[i].Skip {
			continue
		}
		for label, step := range cases[i].allSteps() {
			if kind, _ := step.kind(); kind == want {
				return fmt.Sprintf("test case %q, %s", cases[i].Name, label), true
			}
		}
	}
	return "", false
}

// Step performs exactly one action against the test database.
type Step struct {
	// Script runs one named HCL data operation against the case database.
	Script *ScriptStep `yaml:"script"`
	// Name is a human-readable label used in reporting. It is optional.
	Name string `yaml:"name"`
	// MigrateTo migrates the database to a target version. It accepts an integer
	// non-negative version, "latest", or "0".
	MigrateTo string `yaml:"migrate_to"`
	// ApplySchema applies the desired schema configured for the test run.
	ApplySchema bool `yaml:"apply_schema"`
	// Exec runs raw SQL against the database.
	Exec string `yaml:"exec"`
	// Seed applies environment-scoped SQL seed files from a directory.
	Seed *SeedStep `yaml:"seed"`
	// Dataset loads the rows a dataset manifest describes; see
	// [DatasetStep].
	Dataset *DatasetStep `yaml:"dataset"`
	// Assert runs a query and checks a single condition on the result.
	Assert *Assertion `yaml:"assert"`
	// External runs a program. It reaches no database, and it is refused
	// unless the run authorizes it; see [ExternalStep] and
	// [Options.AllowExternalCommands].
	External *ExternalStep `yaml:"external"`
	// EstablishSchema brings the database to the state a schema source
	// describes, before anything else in the case runs. It is the `schema`
	// block of an Atlas `test "plan"` case.
	EstablishSchema *SchemaSourceStep `yaml:"establish_schema"`
	// ApplyPlan executes a saved plan file against the database. It is the
	// `apply` block of an Atlas `test "plan"` case.
	ApplyPlan *ApplyPlanStep `yaml:"apply_plan"`
	// Log records a message in the report at this position among the steps.
	//
	// It touches no database and cannot fail, so it never changes whether a
	// case passed. It is a step rather than a case-level field because its
	// position is what makes it useful: a message between two statements says
	// which one is about to run.
	Log string `yaml:"log"`
	// Profile marks the step as the change a profiled run measures. It is a
	// marker, not an action: the step still performs exactly one of the
	// actions above. A run without [Options.Profile] or
	// [SchemaOptions.Profile] ignores it, and a run with profiling records
	// every unmarked step before the first marked one as data preparation and
	// measures only the marked steps. A cleanup step and a log step cannot be
	// marked.
	Profile bool `yaml:"profile"`
	// ProfileLimits fail the case when the step exceeds them. They mark the
	// step as Profile does, and they hold on every run: a run without
	// [Options.Profile] measures the steps that carry a non-nil value, under
	// the rules [ProfileOptions] states for a profiled run. A case with such a
	// step then runs in a database of its own, and the other cases run where
	// they do without it. An empty value sets no limit and still has the step
	// measured. A limit here and the same one in [ProfileOptions.Limits] both
	// apply, so the lower of the two decides.
	ProfileLimits *ProfileLimits `yaml:"profile_limits"`
	// Workload runs beside a migrate_to or exec step and reports how its
	// statements fared; see [Workload]. Every other step refuses one, and so
	// does a cleanup step.
	Workload *Workload `yaml:"workload"`
}

// SchemaSourceStep establishes the database state a schema source describes.
//
// It names the source by URL rather than carrying a parsed schema, because the
// runner is handed a loader by its caller: which URL schemes resolve, and how,
// belongs to the command that knows about schema files, not to the test engine
// (stokaro/ptah#1211).
type SchemaSourceStep struct {
	// URL is the desired-state source, `file://snapshots/v1.sql` and the like.
	URL string `yaml:"url"`
}

// ApplyPlanStep executes a saved plan file.
//
// A plan test exists to check that a REVIEWED plan does what it claims on a
// known starting state, so the plan is named by path and read by the same
// reader `schema apply --plan` uses rather than recomputed here. Recomputing
// would test the planner against itself and never notice a plan file that
// stopped matching what the planner now produces.
type ApplyPlanStep struct {
	// URL is the plan file, `file://plans/add_email.plan.hcl`.
	URL string `yaml:"url"`
}

// SeedStep applies SQL seed files using the seeder's
// NNN_description.env.sql convention: files matching Env plus files ending in
// .all.sql are applied in version order. Because the target is a throwaway test
// database, protected-environment and protected-table guards do not apply.
type SeedStep struct {
	// Dir is the directory of seed files. When empty, the run-level seed
	// directory from [Options.SeedDir] or [SchemaOptions.SeedDir] is used.
	Dir string `yaml:"dir"`
	// Env is the seed environment to apply (for example dev or test). It is
	// required; files matching Env plus files ending in .all.sql are applied.
	Env string `yaml:"env"`
}

// Assertion runs Query and checks exactly one of RowCount, Scalar, or
// ErrorContains.
type Assertion struct {
	// Query is the SQL executed by the assertion. It is always required and
	// should be a SELECT: with row_count and scalar it is run as a query, and
	// with error_contains it is run and expected to fail, so a non-SELECT
	// statement would execute its side effects.
	Query string `yaml:"query"`
	// RowCount asserts that Query returns exactly this non-negative number of rows.
	RowCount *int `yaml:"row_count"`
	// Scalar asserts that the first column of the first row of Query, formatted
	// as a string, equals this value. Values are formatted deterministically:
	// []byte and text as their string, time.Time as RFC3339Nano (fractional
	// seconds appear only when non-zero, with trailing zeros removed), SQL NULL
	// as "<nil>", and other types via fmt's default. Select a column as text
	// (for example CAST(col AS TEXT)) to compare its raw stored form.
	Scalar *string `yaml:"scalar"`
	// ErrorContains asserts that running Query fails with an error message that
	// contains this substring.
	ErrorContains string `yaml:"error_contains"`
	// ErrorMatches asserts that running Query fails with an error message the
	// regular expression matches. It is the regexp-shaped sibling of
	// ErrorContains: an unanchored pattern, matched against the whole message.
	ErrorMatches string `yaml:"error_matches"`
	// ExpectAnyError asserts only that running Query fails, without constraining
	// the message. It is what an expected-failure step means when the author
	// named no expectation for the text.
	ExpectAnyError bool `yaml:"expect_any_error"`
	// Match searches the rendered result with an unanchored regular expression
	// when ResultLayout is set. Otherwise it searches the first value as
	// formatted by Scalar.
	Match string `yaml:"match"`
	// True asserts that Query returns a single value the driver reports as
	// true. It is the boolean assertion: a false value is a test failure rather
	// than an invalid test case, so a query returning 0 fails the case and a
	// query returning nothing at all is an error.
	True bool `yaml:"true"`
	// ResultSet asserts that the WHOLE result of Query, rendered in the named
	// layout, equals this value. It is the multi-row, multi-column sibling of
	// Scalar, which reads one value out of the first row.
	//
	// Values are formatted the way Scalar formats one, and the layout decides
	// what surrounds them; see ResultLayout.
	ResultSet *string `yaml:"result_set"`
	// ResultLayout selects how ResultSet and Match render a result. The zero
	// value selects [ResultLayoutCSV] for ResultSet and one value for Match.
	ResultLayout ResultLayout `yaml:"result_layout"`
	// Message is appended to the failure detail of a True assertion, so an
	// author can say what the boolean meant. It is ignored by every other
	// condition.
	Message string `yaml:"message"`
}

// ResultLayout names how a whole result set is rendered for comparison.
type ResultLayout string

const (
	// ResultLayoutCSV renders one row per line, values separated by commas and
	// nothing else -- no header, no quoting. It is the zero value, so an
	// assertion that names no layout compares against it.
	ResultLayoutCSV ResultLayout = "csv"
	// ResultLayoutTable renders a header row, a rule beneath it, and one line
	// per row, each cell padded to its column's width. It is for a result a
	// person reads in a diff rather than one a program parses.
	ResultLayoutTable ResultLayout = "table"
)

// validResultLayout reports whether a layout is one this package renders.
//
// It is one predicate rather than two because the two callers sit at opposite
// ends of the same pipeline: the Atlas `.test.hcl` adapter reads an authored
// `format`, and [Assertion] validation refuses a layout nothing renders. A
// second list here is not a style question -- an adapter that folds an
// unrecognized value onto the default normalizes away the very value this
// refuses, and the validator then never sees one. Measured before the adapter
// stopped folding: `format = "tabel"` compared against CSV and the case passed.
//
// The empty layout is not valid here, and neither caller passes it: [Assertion]
// validation asks only about a layout that was set, and the adapter asks only
// about an attribute that was written. An author who names no layout still gets
// CSV, because that is [Assertion.ResultLayout]'s documented zero value rather
// than an answer this predicate gives.
func validResultLayout(layout ResultLayout) bool {
	return layout == ResultLayoutCSV || layout == ResultLayoutTable
}

// stepKind classifies which action a [Step] performs.
type stepKind int

const (
	stepKindNone stepKind = iota
	stepKindMigrateTo
	stepKindApplySchema
	stepKindExec
	stepKindSeed
	stepKindAssert
	stepKindEstablishSchema
	stepKindApplyPlan
	stepKindExternal
	stepKindLog
	stepKindDataset
	stepKindScript
)

// onCaseSession reports whether the step runs on the session the case holds, whose
// settings and temporary tables the earlier steps made. The other kinds use the
// connection pool or reach no database.
func (s Step) onCaseSession() bool {
	kind, _ := s.kind()
	return kind == stepKindExec || kind == stepKindAssert || kind == stepKindScript
}

// kind reports which single action the step performs and how many actions are
// set. A well-formed step has exactly one action set.
func (s Step) kind() (kind stepKind, setCount int) {
	if strings.TrimSpace(s.MigrateTo) != "" {
		kind = stepKindMigrateTo
		setCount++
	}
	if s.ApplySchema {
		kind = stepKindApplySchema
		setCount++
	}
	if strings.TrimSpace(s.Exec) != "" {
		kind = stepKindExec
		setCount++
	}
	if s.Seed != nil {
		kind = stepKindSeed
		setCount++
	}
	if s.Assert != nil {
		kind = stepKindAssert
		setCount++
	}
	if s.Dataset != nil {
		kind = stepKindDataset
		setCount++
	}
	if s.EstablishSchema != nil {
		kind = stepKindEstablishSchema
		setCount++
	}
	if s.ApplyPlan != nil {
		kind = stepKindApplyPlan
		setCount++
	}
	if s.Script != nil {
		kind = stepKindScript
		setCount++
	}
	if s.External != nil {
		kind = stepKindExternal
		setCount++
	}
	if strings.TrimSpace(s.Log) != "" {
		kind = stepKindLog
		setCount++
	}
	return kind, setCount
}

// validateCases validates a full set of cases, returning the first error found.
func validateCases(cases []Case) error {
	for i := range cases {
		if err := cases[i].validate(); err != nil {
			return fmt.Errorf("case %d: %w", i+1, err)
		}
	}
	return validateUniqueCaseNames(cases, nil)
}

// validateUniqueCaseNames rejects a repeated case name. origins[i] is the file
// case i came from; a nil origins slice omits the file names from the message
// entirely, which is how Go-authored cases report a collision.
//
// Surrounding whitespace is removed before comparing, but case is not folded.
// The two normalizations are not alike, and the difference is measurable rather
// than a matter of taste:
//
//   - `dup` and `dup ` are the same case to the one thing that selects cases.
//     [FilterCases] compiles --run as an unanchored Go regular expression, so
//     `--run dup` selects both, and a reader who writes that expecting one case
//     silently runs two. Accepting that pair would reproduce the exact symptom
//     this check exists to stop.
//
//     The reports are not the argument. Measured: [Report.HTML] emits
//     `case &ldquo;dup &rdquo;`, and a browser collapses runs of whitespace and
//     the edges of a block, not a single interior space, so the rows are
//     distinguishable there; the text report escapes the name with %q and shows
//     it outright.
//
//   - `dup` and `DUP` are not. `--run dup` selects only `dup`, so folding here
//     would reject a pair the filter already keeps apart.
//
// Cases are scanned in slice order and the first collision returns, so the
// reported pair is deterministic. Both loaders sort file names before reading,
// which makes that order stable across runs.
func validateUniqueCaseNames(cases []Case, origins []string) error {
	names := make(dbtestfiles.Names, len(cases))
	for i := range cases {
		var file string
		if i < len(origins) {
			file = origins[i]
		}
		if err := names.Add(cases[i].Name, file); err != nil {
			return err
		}
	}
	return nil
}

// validateCasesForRun validates structural case data and run-level defaults.
func validateCasesForRun(cases []Case, seedDir string) error {
	if err := validateCases(cases); err != nil {
		return err
	}
	if strings.TrimSpace(seedDir) != "" {
		return nil
	}
	for caseIndex := range cases {
		if cases[caseIndex].Skip {
			continue
		}
		for label, step := range cases[caseIndex].allSteps() {
			if step.Seed != nil && strings.TrimSpace(step.Seed.Dir) == "" {
				return fmt.Errorf(
					"case %d: test case %q, %s: seed requires a dir or a run-level seed directory",
					caseIndex+1,
					cases[caseIndex].Name,
					label,
				)
			}
		}
	}
	return nil
}

func (c Case) validate() error {
	if strings.TrimSpace(c.Name) == "" {
		return fmt.Errorf("test case has no name")
	}
	if len(c.Steps) == 0 {
		return fmt.Errorf("test case %q has no steps", c.Name)
	}
	for i := range c.Steps {
		if err := c.Steps[i].validate(); err != nil {
			return fmt.Errorf("test case %q, step %d: %w", c.Name, i+1, err)
		}
	}
	for i := range c.Cleanup {
		if err := c.Cleanup[i].validate(); err != nil {
			return fmt.Errorf("test case %q, cleanup step %d: %w", c.Name, i+1, err)
		}
		if c.Cleanup[i].Profile || c.Cleanup[i].ProfileLimits != nil {
			return fmt.Errorf("test case %q, cleanup step %d: profile marks a change to measure, "+
				"and a cleanup step undoes the case rather than making one", c.Name, i+1)
		}
		if c.Cleanup[i].Workload != nil {
			return fmt.Errorf("test case %q, cleanup step %d: a workload runs beside a change, "+
				"and a cleanup step undoes the case rather than making one", c.Name, i+1)
		}
	}
	return nil
}

func (s Step) validate() error {
	kind, setCount := s.kind()
	if setCount == 0 {
		return fmt.Errorf(
			"step must set exactly one of migrate_to, apply_schema, exec, seed, dataset, assert, " +
				"external, establish_schema, or apply_plan, but none is set")
	}
	if setCount > 1 {
		return fmt.Errorf(
			"step must set exactly one of migrate_to, apply_schema, exec, seed, dataset, assert, "+
				"establish_schema, or apply_plan, but %d are set", setCount)
	}
	if (s.Profile || s.ProfileLimits != nil) && kind == stepKindLog {
		return fmt.Errorf("profile marks a change to measure, and a log step reaches no database")
	}
	if s.ProfileLimits != nil {
		if err := s.ProfileLimits.validate(); err != nil {
			return fmt.Errorf("profile_limits: %w", err)
		}
	}
	if s.Workload != nil {
		if kind != stepKindMigrateTo && kind != stepKindExec {
			return fmt.Errorf("a workload runs beside a migrate_to or exec step, and this is a step of another kind")
		}
		if err := s.Workload.validate(); err != nil {
			return fmt.Errorf("workload: %w", err)
		}
	}
	if kind == stepKindMigrateTo {
		return validateMigrateToTarget(s.MigrateTo)
	}
	if s.Seed != nil {
		return s.Seed.validate()
	}
	if s.Dataset != nil {
		return s.Dataset.validate()
	}
	if s.Assert != nil {
		return s.Assert.validate()
	}
	if s.Script != nil {
		return s.Script.validate()
	}
	if s.External != nil {
		return s.External.validate()
	}
	if s.EstablishSchema != nil {
		return s.EstablishSchema.validate()
	}
	if s.ApplyPlan != nil {
		return s.ApplyPlan.validate()
	}
	return nil
}

// validate refuses a schema step naming no source. An empty URL would apply
// nothing and leave the case running against whatever state it inherited,
// which is the opposite of what the block is for.
func (s *SchemaSourceStep) validate() error {
	if strings.TrimSpace(s.URL) == "" {
		return fmt.Errorf("schema step requires url")
	}
	return nil
}

// validate refuses a plan step naming no plan.
func (s *ApplyPlanStep) validate() error {
	if strings.TrimSpace(s.URL) == "" {
		return fmt.Errorf("apply step requires url")
	}
	return nil
}

func validateMigrateToTarget(target string) error {
	normalized := strings.ToLower(strings.TrimSpace(target))
	if normalized == "latest" {
		return nil
	}
	version, err := strconv.ParseInt(normalized, 10, 64)
	if err != nil || version < 0 {
		return fmt.Errorf(
			"invalid migrate_to target %q: expected a non-negative integer, \"latest\", or \"0\"",
			target,
		)
	}
	return nil
}

func (s *SeedStep) validate() error {
	if strings.TrimSpace(s.Env) == "" {
		return fmt.Errorf("seed requires an env")
	}
	return nil
}

func (a *Assertion) validate() error {
	if strings.TrimSpace(a.Query) == "" {
		return fmt.Errorf("assert requires a query")
	}
	setCount := 0
	if a.RowCount != nil {
		if *a.RowCount < 0 {
			return fmt.Errorf("row_count must be non-negative")
		}
		setCount++
	}
	if a.Scalar != nil {
		setCount++
	}
	if a.ErrorContains != "" {
		setCount++
	}
	if a.ErrorMatches != "" {
		setCount++
		if _, err := regexp.Compile(a.ErrorMatches); err != nil {
			return fmt.Errorf("error_matches is not a valid regular expression: %w", err)
		}
	}
	if a.ExpectAnyError {
		setCount++
	}
	if a.Match != "" {
		setCount++
		if _, err := regexp.Compile(a.Match); err != nil {
			return fmt.Errorf("match is not a valid regular expression: %w", err)
		}
	}
	if a.True {
		setCount++
	}
	if a.ResultSet != nil {
		setCount++
	}
	// A layout beside any other condition is an instruction nothing reads, and
	// a reader who wrote one expects it to have decided something.
	if a.ResultLayout != "" {
		if a.ResultSet == nil && a.Match == "" {
			return fmt.Errorf("result_layout applies to result_set or match")
		}
		if !validResultLayout(a.ResultLayout) {
			return fmt.Errorf("result_layout must be %q or %q, got %q",
				ResultLayoutCSV, ResultLayoutTable, a.ResultLayout)
		}
	}
	// The list is spelled out rather than derived so the message names what an
	// author may write, in the order this function checks it.
	const conditions = "row_count, scalar, result_set, error_contains, error_matches, expect_any_error, match, or true"
	if setCount == 0 {
		return fmt.Errorf("assert must set exactly one of %s, but none is set", conditions)
	}
	if setCount > 1 {
		return fmt.Errorf("assert must set exactly one of %s, but %d are set", conditions, setCount)
	}
	return nil
}
