package sqllint_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/sqllint"
)

// usersSchema declares one table with two columns, as a run supplies it.
func usersSchema() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{Name: "users", StructName: "User"}},
		Fields: []schemamodel.Field{
			{Name: "id", StructName: "User", Type: "INT"},
			{Name: "email", StructName: "User", Type: "TEXT"},
		},
	}
}

// codesOf lists the rules a lint run reported.
func codesOf(findings []sqllint.Finding) []string {
	codes := make([]string, 0, len(findings))
	for _, finding := range findings {
		codes = append(codes, finding.Rule)
	}
	return codes
}

// TestLintSource_AnIndexIsCheckedAgainstTheSuppliedSchema is #1270's criterion
// 7: analysis against a concrete schema state.
//
// Every rule before this read the statement in front of it. A CREATE INDEX
// names a table and columns declared somewhere else, so without a schema the
// linter could only say the statement parses.
func TestLintSource_AnIndexIsCheckedAgainstTheSuppliedSchema(t *testing.T) {
	c := qt.New(t)

	findings, err := sqllint.LintSource(t.Context(),
		sqllint.Source{Name: "index.sql", SQL: "CREATE INDEX idx ON users (nickname);"},
		sqllint.Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: platform.Postgres, Schema: usersSchema()},
	)

	c.Assert(err, qt.IsNil)
	c.Assert(codesOf(findings), qt.DeepEquals, []string{"correctness/index-on-undeclared-column"})
	c.Assert(findings[0].Message, qt.Contains, "nickname")
	c.Assert(findings[0].Message, qt.Contains, "users")
}

// TestLintSource_AnIndexOverDeclaredColumnsIsSilent is the control.
//
// A rule that reported every index would satisfy the test above and mean
// nothing. This is the case that has to stay quiet.
func TestLintSource_AnIndexOverDeclaredColumnsIsSilent(t *testing.T) {
	c := qt.New(t)

	findings, err := sqllint.LintSource(t.Context(),
		sqllint.Source{Name: "index.sql", SQL: "CREATE INDEX idx ON users (email);"},
		sqllint.Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: platform.Postgres, Schema: usersSchema()},
	)

	c.Assert(err, qt.IsNil)
	c.Assert(codesOf(findings), qt.HasLen, 0)
}

// TestLintSource_AnIndexResolvesAgainstItsOwnFile covers the common shape.
//
// A schema file declares its tables and its indexes together, so the check is
// useful with no schema supplied at all -- and a run that supplies one is
// asking about SQL that will meet a database, which is why the schema wins
// where both know the table.
func TestLintSource_AnIndexResolvesAgainstItsOwnFile(t *testing.T) {
	c := qt.New(t)

	findings, err := sqllint.LintSource(t.Context(),
		sqllint.Source{Name: "schema.sql", SQL: "CREATE TABLE users (id INT PRIMARY KEY);\n" +
			"CREATE INDEX idx ON users (email);"},
		sqllint.Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: platform.Postgres},
	)

	c.Assert(err, qt.IsNil)
	c.Assert(codesOf(findings), qt.DeepEquals, []string{"correctness/index-on-undeclared-column"})
}

// TestLintSource_AnIndexOnAnUnknownTableIsSilent keeps the rule from reporting
// what it cannot know.
//
// Neither the file nor a schema declares the table, so the columns are not
// established as missing -- they are unestablished. Reporting them would be the
// confident wrong answer.
func TestLintSource_AnIndexOnAnUnknownTableIsSilent(t *testing.T) {
	c := qt.New(t)

	findings, err := sqllint.LintSource(t.Context(),
		sqllint.Source{Name: "index.sql", SQL: "CREATE INDEX idx ON elsewhere (email);"},
		sqllint.Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: platform.Postgres, Schema: usersSchema()},
	)

	c.Assert(err, qt.IsNil)
	c.Assert(codesOf(findings), qt.HasLen, 0)
}

// TestLintSource_AnExpressionIndexNamesNoColumn is the boundary.
//
// `lower(email)` names no single column, and Columns carries the whole
// expression text for legacy callers -- so a rule reading Columns rather than
// Parts would report a missing column called `lower(email)`.
func TestLintSource_AnExpressionIndexNamesNoColumn(t *testing.T) {
	c := qt.New(t)

	findings, err := sqllint.LintSource(t.Context(),
		sqllint.Source{Name: "index.sql", SQL: "CREATE INDEX idx ON users (lower(email));"},
		sqllint.Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: platform.Postgres, Schema: usersSchema()},
	)

	c.Assert(err, qt.IsNil)
	c.Assert(codesOf(findings), qt.HasLen, 0)
}

// An index can name a part of a ClickHouse Nested column, which the server
// stores as a column of its own, whether the table comes from the supplied
// schema or from the file. A part the type does not have is still reported.
func TestLintSource_AnIndexOverAPartOfANestedColumn(t *testing.T) {
	const table = "CREATE TABLE events (id UInt64, tags Nested(name String, value UInt32)) ENGINE = MergeTree ORDER BY id;\n"
	schema := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Event", Name: "events"}},
		Fields: []schemamodel.Field{
			{StructName: "Event", Name: "id", Type: "UInt64"},
			{StructName: "Event", Name: "tags", Type: "Nested(name String, value UInt32)"},
		},
	}
	tests := []struct {
		name, sql string
		schema    *schemamodel.Database
		want      []string
	}{
		{name: "a part, from the file", sql: table + "CREATE INDEX i ON events (tags.name);", want: make([]string, 0)},
		{name: "a part, from the schema", sql: "CREATE INDEX i ON events (tags.name);", schema: schema, want: make([]string, 0)},
		{name: "no part, from the file", sql: table + "CREATE INDEX i ON events (tags.nme);", want: []string{sqllint.RuleIndexNamesUnknownColumn}},
		{name: "no part, from the schema", sql: "CREATE INDEX i ON events (tags.nme);", schema: schema, want: []string{sqllint.RuleIndexNamesUnknownColumn}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			findings, err := sqllint.LintSource(t.Context(),
				sqllint.Source{Name: "index.sql", SQL: test.sql},
				sqllint.Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: platform.ClickHouse, Schema: test.schema},
			)

			c.Assert(err, qt.IsNil)
			reported := slices.DeleteFunc(codesOf(findings), func(code string) bool { return code == "design/no-primary-key" })
			c.Assert(reported, qt.DeepEquals, test.want)
		})
	}
}

func TestIndexDeclarationIdentity(t *testing.T) {
	for _, tc := range []struct {
		dialect, sql string
		missing      bool
	}{
		{"postgres", "CREATE TABLE a1 PARTITION OF a FOR VALUES FROM(1) TO(10); CREATE INDEX i ON a1(x);", false},
		{"postgres", "CREATE TABLE b AS SELECT * FROM a; CREATE INDEX i ON b(x);", false},
		{"mysql", "CREATE TABLE b(y int PRIMARY KEY) AS SELECT * FROM a; CREATE INDEX i ON b(x);", false},
		{"sqlite", "CREATE TABLE b AS SELECT * FROM a; CREATE INDEX i ON b(x);", false},
		{"postgres", `CREATE TABLE "public"."t"(id int); CREATE INDEX i ON public.t(zz);`, true},
		{"postgres", "CREATE TABLE public.t(id int); CREATE INDEX i ON t(zz);", true},
		{"sqlserver", "CREATE TABLE dbo.[t](id int); CREATE INDEX i ON dbo.t(zz);", true},
		{"postgres", `CREATE TABLE "T"(id int,a int); CREATE TABLE t(id int,b int); CREATE INDEX i ON "T"(a);`, false},
	} {
		t.Run(tc.dialect, func(t *testing.T) {
			c := qt.New(t)
			findings, err := sqllint.LintSource(c.Context(), sqllint.Source{Name: "index.sql", SQL: tc.sql}, sqllint.Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: tc.dialect})
			c.Assert(err, qt.IsNil)
			c.Assert(slices.Contains(codesOf(findings), sqllint.RuleIndexNamesUnknownColumn), qt.Equals, tc.missing, qt.Commentf("%v", findings))
		})
	}
}
