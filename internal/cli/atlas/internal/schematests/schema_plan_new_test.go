package schematests_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasschema"
	"ptah.run/internal/cli/atlas"
	"ptah.run/migration/safety"
)

// `atlas schema plan new` has no oracle: CE aborts the whole `schema plan`
// path and does not know the sub-verb name (see the measurements in
// schema_plan_subverb_surface_test.go). Its flag set comes from the published
// Atlas CLI reference; what the verb does with those flags is not established
// there. The tests below therefore pin two different kinds of claim, and say
// which: SURFACE claims follow the published reference, BEHAVIOR claims are the
// reading this tree implements.

// newSubverbFixture is the additive fixture the `new` tests share: one live
// SQLite table, a desired state with one more.
func newSubverbFixture(c *qt.C, name string) planFixture {
	c.Helper()
	return newPlanFixture(c, name,
		`CREATE TABLE keep_me (id INTEGER PRIMARY KEY);`,
		"CREATE TABLE keep_me (id INTEGER PRIMARY KEY);\nCREATE TABLE added (id INTEGER PRIMARY KEY);")
}

// TestSchemaPlanNewWritesThePlanFileWithoutASaveFlag is the load-bearing
// behavior claim of this sub-verb, and the one nothing measured settles: Atlas
// registers neither --save nor --dry-run on `new`, and its documented purpose
// is to create the plan file, so it must write one unasked.
//
// The assertion is the FILE, not the exit code: `schema plan` with no save
// destination prints the plan document to stdout and exits 0, so an
// implementation that forgot to force saving would pass any exit-code check
// while producing nothing.
func TestSchemaPlanNewWritesThePlanFileWithoutASaveFlag(t *testing.T) {
	c := qt.New(t)
	dir := chdirToScratchC(c)
	fixture := newSubverbFixture(c, "new-default")

	stdout, stderr, err := runSchemaPlanSubverbStreams(atlas.NewCompatCommand("atlas"), "new", fixture.args()...)

	c.Assert(err, qt.IsNil, qt.Commentf("%s%s", stdout, stderr))
	matches, globErr := filepath.Glob(filepath.Join(dir, "*"+atlasschema.PlanFileSuffixHCL))
	c.Assert(globErr, qt.IsNil)
	c.Assert(matches, qt.HasLen, 1, qt.Commentf("stdout=%q", stdout))
	// The default name is the Atlas UTC timestamp, as on `schema plan --save`.
	c.Assert(filepath.Base(matches[0]), qt.Matches, `\d{14}\.plan\.hcl`)
	c.Assert(stdout, qt.Contains, "Plan saved to file://")
	// The plan document must not also be dumped to stdout: that is the
	// no-destination branch of `schema plan`, and reaching it here would mean
	// the file was a side effect rather than the point.
	c.Assert(stdout, qt.Not(qt.Contains), "migration = <<-SQL")

	plan, planFormat, readErr := readPlanDocument(c, matches[0])
	c.Assert(readErr, qt.IsNil)
	c.Assert(planFormat, qt.Equals, atlasschema.PlanFormatHCL)
	c.Assert(plan.Statements, qt.HasLen, 1)
	c.Assert(plan.Statements[0].SQL, qt.Contains, `CREATE TABLE "added"`)
	c.Assert(plan.Statements[0].Severity, qt.Equals, safety.Safe)
}

// TestSchemaPlanNewDoesNotEmitInternalProvenance pins that development
// provenance stays out of operator-facing output.
func TestSchemaPlanNewDoesNotEmitInternalProvenance(t *testing.T) {
	c := qt.New(t)
	chdirToScratchC(c)
	fixture := newSubverbFixture(c, "new-note")

	stdout, stderr, err := runSchemaPlanSubverbStreams(atlas.NewCompatCommand("atlas"), "new", fixture.args()...)

	c.Assert(err, qt.IsNil, qt.Commentf("%s%s", stdout, stderr))
	c.Assert(stderr, qt.Equals, "")
	c.Assert(stdout, qt.Not(qt.Contains), "stokaro/ptah#")
}

// TestSchemaPlanNewHonorsOutputPathAndFormat proves --output still selects both
// the destination and the encoding, which is the half of `schema plan` that
// forcing --save on must not have disturbed.
func TestSchemaPlanNewHonorsOutputPathAndFormat(t *testing.T) {
	c := qt.New(t)
	dir := chdirToScratchC(c)
	fixture := newSubverbFixture(c, "new-output")

	tests := []struct {
		name       string
		file       string
		wantFormat atlasschema.PlanFormat
	}{
		{name: "hcl", file: "chosen.plan.hcl", wantFormat: atlasschema.PlanFormatHCL},
		{name: "json", file: "chosen.plan.json", wantFormat: atlasschema.PlanFormatJSON},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			path := filepath.Join(dir, test.file)

			out, err := runSchemaPlanSubverb(atlas.NewCompatCommand("atlas"), "new",
				fixture.args("--output", path)...)

			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			_, planFormat, readErr := readPlanDocument(c, path)
			c.Assert(readErr, qt.IsNil)
			c.Assert(planFormat, qt.Equals, test.wantFormat)
		})
	}
}

// TestSchemaPlanNewNamingFlagsBehaveAsOnTheParent covers the three naming
// paths, including the one where both flags are given. The default-name case
// and the --name case are separated by asserting the FILE NAME, not just that
// some plan file exists: a `new` that ignored --name would still write a plan.
func TestSchemaPlanNewNamingFlagsBehaveAsOnTheParent(t *testing.T) {
	t.Run("name", func(t *testing.T) {
		c := qt.New(t)
		dir := chdirToScratchC(c)
		fixture := newSubverbFixture(c, "new-name")

		out, err := runSchemaPlanSubverb(atlas.NewCompatCommand("atlas"), "new",
			fixture.args("--name", "release-42")...)

		c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
		_, statErr := os.Stat(filepath.Join(dir, "release-42.plan.hcl"))
		c.Assert(statErr, qt.IsNil)
	})

	t.Run("name_format", func(t *testing.T) {
		c := qt.New(t)
		dir := chdirToScratchC(c)
		fixture := newSubverbFixture(c, "new-name-format")

		// .ToHashSafe, not .ToHash. The subject here is the --name-format flag,
		// and .ToHash is Base64: six of its characters contain a path
		// separator about nine times in a hundred, so this row failed for
		// changes that had nothing to do with it whenever the schema's bytes
		// moved. The refusal it tripped is correct and is asserted by
		// name_format_refuses_a_path_separator below; this row should measure
		// the flag rather than the alphabet.
		out, err := runSchemaPlanSubverb(atlas.NewCompatCommand("atlas"), "new",
			fixture.args("--name-format", "plan_{{ slice .ToHashSafe 0 6 }}")...)

		c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
		matches, globErr := filepath.Glob(filepath.Join(dir, "plan_*.plan.hcl"))
		c.Assert(globErr, qt.IsNil)
		c.Assert(matches, qt.HasLen, 1)
		c.Assert(filepath.Base(matches[0]), qt.Matches, `plan_.{6}\.plan\.hcl`)
	})

	t.Run("name_format_refuses_a_path_separator", func(t *testing.T) {
		// The control the row above provides only by accident, and only nine
		// times in a hundred. A plan name is a file name, so a format
		// producing a separator has to be refused rather than written somewhere the
		// caller did not ask for; asserting it on a literal separator makes the
		// refusal measured on every run instead of when the hash happens to
		// carry one (stokaro/ptah#2236).
		c := qt.New(t)
		chdirToScratchC(c)
		fixture := newSubverbFixture(c, "new-name-format-separator")

		out, err := runSchemaPlanSubverb(atlas.NewCompatCommand("atlas"), "new",
			fixture.args("--name-format", "plans/{{ slice .ToHashSafe 0 6 }}")...)

		c.Assert(err, qt.IsNotNil, qt.Commentf("%s", out))
		c.Assert(err.Error(), qt.Contains, "contains a path separator")
	})

	t.Run("name_and_name_format_are_mutually_exclusive", func(t *testing.T) {
		c := qt.New(t)
		dir := chdirToScratchC(c)
		fixture := newSubverbFixture(c, "new-name-both")

		out, err := runSchemaPlanSubverb(atlas.NewCompatCommand("atlas"), "new",
			fixture.args("--name", "a", "--name-format", "b")...)

		c.Assert(err, qt.ErrorMatches,
			`if any flags in the group \[name name-format\] are set none of the others can be.*`,
			qt.Commentf("%s", out))
		assertNoPlanFileWritten(c, dir)
	})

	t.Run("malformed_name_format_writes_nothing", func(t *testing.T) {
		c := qt.New(t)
		dir := chdirToScratchC(c)
		fixture := newSubverbFixture(c, "new-name-bad")

		out, err := runSchemaPlanSubverb(atlas.NewCompatCommand("atlas"), "new",
			fixture.args("--name-format", "{{ .Nope }")...)

		c.Assert(err, qt.IsNotNil)
		assertNoPlanFileWritten(c, dir)
		c.Assert(out, qt.Not(qt.Contains), "Plan saved to")
	})
}

// TestSchemaPlanNewRefusesToOverwriteADefaultNamedPlan asserts the protected
// state: a second run with the same plan name must leave the FIRST plan's
// bytes in place. Asserting only the error would pass an implementation that
// truncated the reviewed plan and then complained.
func TestSchemaPlanNewRefusesToOverwriteADefaultNamedPlan(t *testing.T) {
	c := qt.New(t)
	dir := chdirToScratchC(c)
	fixture := newSubverbFixture(c, "new-collision")
	path := filepath.Join(dir, "pinned.plan.hcl")

	first, err := runSchemaPlanSubverb(atlas.NewCompatCommand("atlas"), "new",
		fixture.args("--name", "pinned")...)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", first))
	before, err := os.ReadFile(path)
	c.Assert(err, qt.IsNil)

	second, err := runSchemaPlanSubverb(atlas.NewCompatCommand("atlas"), "new",
		fixture.args("--name", "pinned")...)

	c.Assert(err, qt.IsNotNil)
	c.Assert(second, qt.Contains, "already exists; pass --name or --output")
	after, readErr := os.ReadFile(path)
	c.Assert(readErr, qt.IsNil)
	c.Assert(string(after), qt.Equals, string(before))
}

// TestSchemaPlanNewOnASyncedSchemaWritesNoPlan covers the branch where there is
// nothing to plan. `new` must not manufacture an empty plan file just because
// its documented job is to produce one — an empty plan applies cleanly and
// changes nothing, which reads as success.
func TestSchemaPlanNewOnASyncedSchemaWritesNoPlan(t *testing.T) {
	c := qt.New(t)
	dir := chdirToScratchC(c)
	fixture := newPlanFixture(c, "new-synced",
		`CREATE TABLE keep_me (id INTEGER PRIMARY KEY);`,
		`CREATE TABLE keep_me (id INTEGER PRIMARY KEY);`)

	out, err := runSchemaPlanSubverb(atlas.NewCompatCommand("atlas"), "new", fixture.args()...)

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, "Schema is synced, no changes to be made.")
	assertNoPlanFileWritten(c, dir)
}

// TestSchemaPlanNewRefusesUnimplementedTransitionFlags proves the sub-verb
// refuses through the SAME table the parent uses, and names itself while doing
// it: a diagnostic that says `atlas schema plan` after the operator typed
// `atlas schema plan new` sends them to the wrong command's help.
func TestSchemaPlanNewRefusesUnimplementedTransitionFlags(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want string
	}{
		{name: "repo", args: []string{"--repo", "atlas://app"}, want: "accepts --repo, but schema repositories require a hosted registry"},
		// --format left this table: `new` produces a plan document, so it
		// renders one. TestSchemaPlanNewFormatRendersTheTemplate has it.
		{name: "lock_timeout", args: []string{"--lock-timeout", "10s"}, want: "accepts --lock-timeout, but Ptah does not implement"},
		{name: "schema", args: []string{"--schema", "public"}, want: "accepts --schema, but Ptah only supports"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := chdirToScratchC(c)
			fixture := newSubverbFixture(c, "new-reject")

			out, err := runSchemaPlanSubverb(atlas.NewCompatCommand("atlas"), "new",
				fixture.args(test.args...)...)

			c.Assert(err, qt.IsNotNil)
			c.Assert(out, qt.Contains, "atlas schema plan new "+test.want)
			assertNoPlanFileWritten(c, dir)
		})
	}
}

// TestSchemaPlanNewRejectsPositionalArguments pins the captured usage line
// `atlas schema plan new [flags]`, which has no positional — unlike the parent
// `atlas schema plan [flags] [name]`.
func TestSchemaPlanNewRejectsPositionalArguments(t *testing.T) {
	c := qt.New(t)
	dir := chdirToScratchC(c)
	fixture := newSubverbFixture(c, "new-positional")

	out, err := runSchemaPlanSubverb(atlas.NewCompatCommand("atlas"), "new",
		fixture.args("some-name")...)

	c.Assert(err, qt.IsNotNil)
	assertNoPlanFileWritten(c, dir)
	c.Assert(out, qt.Not(qt.Contains), "Plan saved to")
}

// TestSchemaPlanNewEditRoundTripsTheStatementsVerbatim covers the branch that
// cost the parent a defect: an editor session that changes nothing must produce
// the same document.
func TestSchemaPlanNewEditRoundTripsTheStatementsVerbatim(t *testing.T) {
	c := qt.New(t)
	dir := chdirToScratchC(c)
	fixture := newPlanFixture(c, "new-edit",
		"CREATE TABLE keep_me (id INTEGER PRIMARY KEY);\nCREATE TABLE drop_me (id INTEGER);",
		`CREATE TABLE keep_me (id INTEGER PRIMARY KEY);`)
	withoutEdit := filepath.Join(dir, "without.plan.hcl")
	withEdit := filepath.Join(dir, "with.plan.hcl")

	// The name is pinned because the default is a timestamp with one-second
	// resolution, so the two runs disagree whenever they straddle a second
	// boundary -- rare locally, routine on CI. This test is about the editor
	// round trip, not about naming.
	out, err := runSchemaPlanSubverb(atlas.NewCompatCommand("atlas"), "new",
		fixture.args("--name", "roundtrip", "--output", withoutEdit)...)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))

	installScriptEditor(t, "true")
	out, err = runSchemaPlanSubverb(atlas.NewCompatCommand("atlas"), "new",
		fixture.args("--name", "roundtrip", "--output", withEdit, "--edit")...)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))

	plain, readErr := os.ReadFile(withoutEdit)
	c.Assert(readErr, qt.IsNil)
	edited, readErr := os.ReadFile(withEdit)
	c.Assert(readErr, qt.IsNil)
	c.Assert(string(edited), qt.Equals, string(plain))
	c.Assert(string(edited), qt.Contains, "DROP TABLE")
}

func TestSchemaPlanNewSavesAnIncludeSelection(t *testing.T) {
	c := qt.New(t)
	dir := chdirToScratchC(c)
	fixture := newSubverbFixture(c, "included")
	stdout, stderr, err := runSchemaPlanSubverbStreams(atlas.NewCompatCommand("atlas"), "new", fixture.args("--include", "added")...)
	c.Assert(err, qt.IsNil, qt.Commentf("%s%s", stdout, stderr))
	files, err := filepath.Glob(filepath.Join(dir, "*.json"))
	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.HasLen, 1)
	plan, format, err := readPlanDocument(c, files[0])
	c.Assert(err, qt.IsNil)
	c.Assert(format, qt.Equals, atlasschema.PlanFormatJSON)
	c.Assert(plan.Include, qt.DeepEquals, []string{"added"})
	c.Assert(plan.SQL(), qt.Contains, `CREATE TABLE "added"`)
}
