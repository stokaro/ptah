package dbtest_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/dbtest"
)

// TestParseAtlasTestCases_CatchAssertAndLog translates the step blocks this
// slice added (stokaro/ptah#2866).
//
// The assertions are on what each block becomes in the shared model rather than
// on the runner's verdict, because the translation is where the meaning is
// decided: `catch` with a pattern is a different expectation from `catch`
// without one, and both look alike from the outside once they have passed.
func TestParseAtlasTestCases_CatchAssertAndLog(t *testing.T) {
	const document = `
test "schema" "translated" {
  log {
    message = "starting"
  }
  catch {
    sql = "SELECT * FROM nope"
  }
  catch {
    sql   = "SELECT * FROM nope"
    error = "no such .able"
  }
  assert {
    sql           = "SELECT 1"
    error_message = "the invariant"
  }
  exec {
    sql   = "SELECT 'ada'"
    match = "^a.a$"
  }
}
`

	c := qt.New(t)

	cases, err := dbtest.ParseAtlasTestCases([]byte(document), "s.test.hcl", dbtest.AtlasTestKindSchema)

	c.Assert(err, qt.IsNil)
	c.Assert(cases, qt.HasLen, 1)
	steps := cases[0].Steps
	c.Assert(steps, qt.HasLen, 5)

	c.Assert(steps[0].Log, qt.Equals, "starting")

	// No pattern: the expectation is that something failed, and nothing more.
	c.Assert(steps[1].Assert.ExpectAnyError, qt.IsTrue)
	c.Assert(steps[1].Assert.ErrorMatches, qt.Equals, "")

	// With a pattern: a regular expression rather than the substring the native
	// YAML condition takes, so the two do not share a field.
	c.Assert(steps[2].Assert.ErrorMatches, qt.Equals, "no such .able")
	c.Assert(steps[2].Assert.ErrorContains, qt.Equals, "")
	c.Assert(steps[2].Assert.ExpectAnyError, qt.IsFalse)

	c.Assert(steps[3].Assert.True, qt.IsTrue)
	c.Assert(steps[3].Assert.Message, qt.Equals, "the invariant")

	c.Assert(steps[4].Assert.Match, qt.Equals, "^a.a$")
	c.Assert(steps[4].Assert.Scalar, qt.IsNil)
}

// TestParseAtlasTestCases_AnExecWithoutAnAssertionStaysAStatement is the
// control on the row above.
//
// `exec` is a statement until an attribute turns it into an assertion, and a
// translation that made every `exec` an assertion would satisfy every positive
// row while quietly checking a result nobody asked about.
func TestParseAtlasTestCases_AnExecWithoutAnAssertionStaysAStatement(t *testing.T) {
	c := qt.New(t)

	cases, err := dbtest.ParseAtlasTestCases(
		[]byte("test \"schema\" \"plain\" {\n  exec {\n    sql = \"SELECT 1\"\n  }\n}\n"),
		"s.test.hcl", dbtest.AtlasTestKindSchema)

	c.Assert(err, qt.IsNil)
	c.Assert(cases[0].Steps, qt.HasLen, 1)
	c.Assert(cases[0].Steps[0].Exec, qt.Equals, "SELECT 1")
	c.Assert(cases[0].Steps[0].Assert, qt.IsNil)
}

// TestParseAtlasTestCases_StepRefusals_FailurePath keeps every new block
// failing closed, with the source location an author needs.
//
// The `output` beside `match` row is the one worth having: honoring one of them
// silently would leave a typo in the other as an unchecked statement, which is
// the shape the whole fail-closed rule exists for.
func TestParseAtlasTestCases_StepRefusals_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		document string
		want     string
	}{
		{
			name:     "exec takes output or match, not both",
			document: "test \"schema\" \"a\" {\n  exec {\n    sql    = \"SELECT 1\"\n    output = \"1\"\n    match  = \"1\"\n  }\n}\n",
			want:     ".*s.test.hcl:2: `exec` takes `output` or `match`, not both.*",
		},
		{
			name:     "exec rejects an unknown attribute",
			document: "test \"schema\" \"a\" {\n  exec {\n    sql  = \"SELECT 1\"\n    nope = \"x\"\n  }\n}\n",
			want:     ".*`exec` does not take \\[nope\\].*",
		},
		{
			name:     "catch rejects an unknown attribute",
			document: "test \"schema\" \"a\" {\n  catch {\n    sql  = \"SELECT 1\"\n    nope = \"x\"\n  }\n}\n",
			want:     ".*`catch` does not take \\[nope\\].*",
		},
		{
			name:     "assert rejects an unknown attribute",
			document: "test \"schema\" \"a\" {\n  assert {\n    sql  = \"SELECT 1\"\n    nope = \"x\"\n  }\n}\n",
			want:     ".*`assert` does not take \\[nope\\].*",
		},
		{
			name:     "log rejects an unknown attribute",
			document: "test \"schema\" \"a\" {\n  log {\n    message = \"m\"\n    nope    = \"x\"\n  }\n}\n",
			want:     ".*`log` does not take \\[nope\\].*",
		},
		{
			name:     "log requires its message",
			document: "test \"schema\" \"a\" {\n  log {\n  }\n}\n",
			want:     ".*`log` requires message.*",
		},
		{
			name:     "catch requires its statement",
			document: "test \"schema\" \"a\" {\n  catch {\n    error = \"x\"\n  }\n}\n",
			want:     ".*`catch` requires sql.*",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, err := dbtest.ParseAtlasTestCases([]byte(test.document), "s.test.hcl", dbtest.AtlasTestKindSchema)

			c.Assert(err, qt.ErrorMatches, test.want)
		})
	}
}

// TestParseAtlasTestCases_ANullLeavesAnOptionalAttributeUnset covers the usual
// HCL way to leave an attribute out of some instances of a for_each case. A
// null in a conditional has the type of the other branch, and a null literal
// has no type, so both spellings are here.
func TestParseAtlasTestCases_ANullLeavesAnOptionalAttributeUnset(t *testing.T) {
	tests := []struct {
		name string
		body string
		want dbtest.Step
	}{
		{
			name: "exec output and format",
			body: "exec {\n sql = \"SELECT 1\"\n output = each.value == \"\" ? null : each.value\n format = null\n}",
			want: dbtest.Step{Exec: "SELECT 1"},
		},
		{
			name: "exec match",
			body: "exec {\n sql = \"SELECT 1\"\n match = null\n}",
			want: dbtest.Step{Exec: "SELECT 1"},
		},
		{
			name: "catch error",
			body: "catch {\n sql = \"SELECT 1\"\n error = each.value == \"\" ? null : each.value\n}",
			want: dbtest.Step{Assert: &dbtest.Assertion{Query: "SELECT 1", ExpectAnyError: true}},
		},
		{
			name: "assert error_message",
			body: "assert {\n sql = \"SELECT 1\"\n error_message = null\n}",
			want: dbtest.Step{Assert: &dbtest.Assertion{Query: "SELECT 1", True: true}},
		},
		{
			name: "external working_dir and output",
			body: "external {\n program = [\"true\"]\n working_dir = null\n output = null\n}",
			want: dbtest.Step{Name: "external", External: &dbtest.ExternalStep{Program: []string{"true"}}},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			document := "test \"schema\" \"a\" {\n for_each = { b = \"\" }\n skip = each.value == \"\" ? null : true\n" +
				" parallel = null\n" + test.body + "\n}\n"

			cases, err := dbtest.ParseAtlasTestCases([]byte(document), "s.test.hcl", dbtest.AtlasTestKindSchema)

			c.Assert(err, qt.IsNil)
			c.Assert(cases, qt.HasLen, 1)
			c.Assert(cases[0].Steps, qt.DeepEquals, []dbtest.Step{test.want})
			c.Assert(cases[0].Skip, qt.IsFalse)
			c.Assert(cases[0].Parallel, qt.IsFalse)
		})
	}
}

// TestParseAtlasTestCases_ANullWhereAValueIsRequired_FailurePath reads the
// typed null of a conditional and the null literal, and expects the place and
// the attribute in the message.
func TestParseAtlasTestCases_ANullWhereAValueIsRequired_FailurePath(t *testing.T) {
	for _, test := range []struct{ name, kind, body, want string }{
		{"statement", "schema", "exec {\n sql = true ? null : \"SELECT 1\"\n}", `s\.test\.hcl:3: sql must not be null`},
		{"cleanup statement", "schema", "cleanup {\n sql = null\n}", `s\.test\.hcl:3: sql must not be null`},
		{"message", "schema", "log {\n message = null\n}", `s\.test\.hcl:3: message must not be null`},
		{"version", "migrate", "migrate {\n to = null\n}", `s\.test\.hcl:3: to must not be null`},
		{"address", "plan", "apply {\n url = null\n}", `s\.test\.hcl:3: url must not be null`},
		{
			"program element", "schema", "external {\n program = [\"echo\", true ? null : \"x\"]\n}",
			`s\.test\.hcl:3: program element 2 must not be null`,
		},
		{
			"program list element", "schema", "external {\n program = tolist([null, \"x\"])\n}",
			`s\.test\.hcl:3: program element 1 must not be null`,
		},
		{"program", "schema", "external {\n program = null\n}", `s\.test\.hcl:3: program must not be null`},
		{
			"typed program", "schema", "external {\n program = true ? null : [\"x\"]\n}",
			`s\.test\.hcl:3: program must not be null`,
		},
		{
			"script variable", "script", "script \"query\" {\n file = \"q.hcl\"\n vars = { a = null }\n}",
			`script variable "a" must be a scalar at s\.test\.hcl:4,.*`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			document := "test \"" + test.kind + "\" \"a\" {\n" + test.body + "\n}\n"

			cases, err := dbtest.ParseAtlasTestCases([]byte(document), "s.test.hcl", dbtest.AtlasTestKind(test.kind))

			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(cases, qt.IsNil)
		})
	}
}

func TestParseAtlasTestCases_NestedBlocks_FailurePath(t *testing.T) {
	for _, tt := range []struct{ name, document, want string }{
		{"variable", "variable \"v\" {\n default=1\n validation { condition=false }\n}\n", `3: .*validation.*`},
		{"migrate", "test \"migrate\" \"a\" {\n migrate {\n to=\"1\"\n expect \"profile\" {}\n }\n}", `4: .*expect.*`},
		{"another kind", "test \"schema\" \"a\" {\n exec {\n sql=\"SELECT 1\"\n bogus {}\n }\n}", `4: .*bogus.*`},
		{"empty iteration", "test \"migrate\" \"a\" {\n for_each=[]\n assert {\n sql=\"SELECT 1\"\n bogus {}\n }\n}", `5: .*bogus.*`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			cases, err := dbtest.ParseAtlasTestCases([]byte(tt.document), "s.test.hcl", dbtest.AtlasTestKindMigrate)
			c.Assert(err, qt.ErrorMatches, `.*s\.test\.hcl:`+tt.want)
			c.Assert(cases, qt.IsNil)
		})
	}
}

func TestAtlasAssert_RequiresOneValue_FailurePath(t *testing.T) {
	for _, tt := range []struct{ name, query, want string }{
		{"rows", "SELECT 1 UNION ALL SELECT 0", "more than one row"},
		{"columns", "SELECT 1, 0", "2 columns"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			doc := `test "migrate" "a" {
 assert {sql="` + tt.query + `"}
}`
			cases, err := dbtest.ParseAtlasTestCases([]byte(doc), "s.test.hcl", dbtest.AtlasTestKindMigrate)
			c.Assert(err, qt.IsNil)
			report, err := dbtest.RunMigrationTest(c.Context(), dbtest.Options{Runtime: selectedRuntime(c), Cases: cases})
			c.Assert(err, qt.IsNil)
			c.Assert(report.Failed(), qt.IsTrue)
			c.Assert(report.Cases[0].Steps[0].Detail, qt.Contains, tt.want)
		})
	}
}

func TestAtlasMatch_UsesRenderedResult_HappyPath(t *testing.T) {
	for _, tt := range []struct{ name, format, pattern string }{
		{"default", "", "needle"},
		{"csv", `format="csv"`, "2,second"},
		{"table", `format="table"`, "header"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			doc := `test "migrate" "a" {
 exec {
  sql="SELECT 1 AS a,'needle' AS header UNION ALL SELECT 2,'second'"
  match="` + tt.pattern + `"
  ` + tt.format + `
 }
}`
			cases, err := dbtest.ParseAtlasTestCases([]byte(doc), "s.test.hcl", dbtest.AtlasTestKindMigrate)
			c.Assert(err, qt.IsNil)
			report, err := dbtest.RunMigrationTest(c.Context(), dbtest.Options{Runtime: selectedRuntime(c), Cases: cases})
			c.Assert(err, qt.IsNil)
			c.Assert(report.Failed(), qt.IsFalse)
		})
	}
}
