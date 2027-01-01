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

// A CREATE TABLE the parser refuses changes nothing about the table an earlier
// statement of the file created, so an index after it is still checked. One that
// replaces the table makes its columns unknown.
func TestLintSource_ARefusedCreateTable(t *testing.T) {
	const users = "CREATE TABLE users (id int PRIMARY KEY, nick text); "
	for _, test := range []struct {
		name    string
		sql     string
		missing bool
	}{
		{"if not exists", users + "CREATE TABLE IF NOT EXISTS users (nick text) WEIRD STUFF; CREATE INDEX i ON users (zzz);", true},
		{"plain", users + "CREATE TABLE users (nick text) WEIRD STUFF; CREATE INDEX i ON users (zzz);", true},
		{"after a block that ran before the table", "DO $$ BEGIN PERFORM 1; END $$; " + users + "CREATE TABLE IF NOT EXISTS users (nick text) WEIRD STUFF; CREATE INDEX i ON users (zzz);", true},
		{"after a block that can drop the table", users + "DO $$ BEGIN DROP TABLE users; END $$; CREATE TABLE IF NOT EXISTS users (zzz text) WEIRD STUFF; CREATE INDEX i ON users (zzz);", false},
		{"or replace", users + "CREATE OR REPLACE TABLE users (zzz text) WEIRD STUFF; CREATE INDEX i ON users (zzz);", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			findings, err := sqllint.LintSource(t.Context(), sqllint.Source{Name: "index.sql", SQL: test.sql}, sqllint.Options{
				SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: platform.Postgres,
			})

			c.Assert(err, qt.IsNil)
			c.Assert(slices.Contains(codesOf(findings), sqllint.RuleIndexNamesUnknownColumn), qt.Equals, test.missing,
				qt.Commentf("%v", findings))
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

func TestAlterColumnsInStatementOrder(t *testing.T) {
	for _, tc := range []struct {
		name, sql string
		missing   bool
	}{
		{"add", "ALTER TABLE t ADD d int; CREATE INDEX i ON t(d);", false},
		{"rename", "ALTER TABLE t RENAME COLUMN c TO d; CREATE INDEX i ON t(d);", false},
		{"rename table", "ALTER TABLE t RENAME TO r; CREATE INDEX i ON r(d);", true},
		{"drop", "ALTER TABLE t DROP COLUMN c; CREATE INDEX i ON t(c);", true},
		{"index precedes add", "CREATE INDEX i ON t(d); ALTER TABLE t ADD d int;", true},
		{"index precedes drop", "CREATE INDEX i ON t(c); ALTER TABLE t DROP COLUMN c;", false},
		{"unread", "ALTER TABLE t UNSUPPORTED d; CREATE INDEX i ON t(d);", false},
		{"unrelated", "ALTER TABLE r UNSUPPORTED d; CREATE INDEX i ON t(d);", true},
	} {
		for _, dialect := range []string{platform.Postgres, platform.MySQL} {
			t.Run(dialect+"/"+tc.name, func(t *testing.T) {
				c := qt.New(t)
				findings, err := sqllint.LintSource(t.Context(), sqllint.Source{SQL: "CREATE TABLE t(id int PRIMARY KEY,c int);" + tc.sql}, sqllint.Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: dialect})
				c.Assert(err, qt.IsNil)
				c.Assert(slices.Contains(codesOf(findings), sqllint.RuleIndexNamesUnknownColumn), qt.Equals, tc.missing, qt.Commentf("%v", findings))
			})
		}
	}
}

func TestPrimaryKeysAddedAfterCreate(t *testing.T) {
	c := qt.New(t)
	findings, err := sqllint.LintSource(t.Context(), sqllint.Source{SQL: `CREATE TABLE t(a int); CREATE TABLE public.u (b int);
 ALTER TABLE t ADD PRIMARY KEY(a);
 ALTER TABLE ONLY public.u ADD CONSTRAINT u_pkey PRIMARY KEY (b);`}, sqllint.Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: platform.Postgres})
	c.Assert(err, qt.IsNil)
	c.Assert(codesOf(findings), qt.Not(qt.Contains), sqllint.RuleTableWithoutPrimaryKey)
}

// The supplied schema is where the file starts: a statement of the file changes
// the columns an index after it can name.
func TestLintSource_AFileChangesTheSuppliedSchema(t *testing.T) {
	const createdAgain = "CREATE TABLE IF NOT EXISTS users (id int PRIMARY KEY, nick text); CREATE INDEX i ON users (nick);"
	tests := []struct {
		name    string
		sql     string
		missing bool
	}{
		{"an added column", "ALTER TABLE users ADD nick text; CREATE INDEX i ON users (nick);", false},
		{"an index before the addition", "CREATE INDEX i ON users (nick); ALTER TABLE users ADD nick text;", true},
		{"a dropped column", "ALTER TABLE users DROP COLUMN email; CREATE INDEX i ON users (email);", true},
		{"a renamed table", "ALTER TABLE users RENAME TO people; CREATE INDEX i ON people (nick);", true},
		{"a schema-qualified name", "CREATE INDEX i ON public.users (nick);", true},
		{"a table the file creates too", "CREATE TABLE users (nick text PRIMARY KEY); CREATE INDEX i ON users (nick);", true},
		{"a table the file drops and creates", "DROP TABLE users; CREATE TABLE users (nick text PRIMARY KEY); CREATE INDEX i ON users (nick);", false},
		{"a dropped and created table without the column", "DROP TABLE users; CREATE TABLE users (nick text PRIMARY KEY); CREATE INDEX i ON users (email);", true},
		{"a table the file renames and creates", "ALTER TABLE users RENAME TO old; CREATE TABLE users (nick text PRIMARY KEY); CREATE INDEX i ON users (nick);", false},
		{"the renamed table", "ALTER TABLE users RENAME TO old; CREATE TABLE users (nick text PRIMARY KEY); CREATE INDEX i ON old (nick);", true},
		{"a dropped schema", "DROP SCHEMA public CASCADE; CREATE TABLE users (nick text PRIMARY KEY); CREATE INDEX i ON users (nick);", false},
		{"a statement nothing read", "DO $$ BEGIN DROP TABLE users; END $$; CREATE TABLE users (nick text PRIMARY KEY); CREATE INDEX i ON users (nick);", false},
		{"a replaced table", "CREATE OR REPLACE TABLE users (nick text PRIMARY KEY); CREATE INDEX i ON users (nick);", false},
		{"a drop with a clause nothing read", "DROP TABLE users CASCADE CONSTRAINTS; CREATE INDEX i ON users (nick);", false},
		{"a statement nothing read beside an index", "DO $$ BEGIN PERFORM 1; END $$; CREATE INDEX i ON users (nick);", true},
		{"a truncated table", "TRUNCATE orders; " + createdAgain, true},
		{"a locked table", "LOCK TABLE orders; " + createdAgain, true},
		{"a selected database", "USE shop; " + createdAgain, true},
		{"a transaction", "BEGIN; " + createdAgain, true},
		{"a routine whose body drops the table", "CREATE FUNCTION f() RETURNS void LANGUAGE sql AS $$ DROP TABLE users $$; " + createdAgain, true},
		{"a dropped object of another kind nothing read", "DROP WEIRD users; " + createdAgain, true},
		{"a call", "CALL rebuild(); " + createdAgain, false},
		{"a renamed schema", "ALTER SCHEMA public RENAME TO old; " + createdAgain, false},
		{"a block that drops the table", "BEGIN DROP TABLE users; END; " + createdAgain, false},
		{"a refused second declaration", "CREATE TABLE IF NOT EXISTS users (nick text) WEIRD STUFF; CREATE INDEX i ON users (nick);", true},
		{"a refused declaration after a call", "CALL rebuild(); CREATE TABLE users (nick text) WEIRD STUFF; CREATE INDEX i ON users (nick);", false},
		{"a table without columns", "CREATE INDEX i ON bare (email);", false},
	}
	schema := usersSchema()
	schema.Tables = append(schema.Tables, schemamodel.Table{Name: "bare", StructName: "Bare"})
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			findings, err := sqllint.LintSource(t.Context(), sqllint.Source{Name: "index.sql", SQL: test.sql}, sqllint.Options{
				SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: platform.Postgres, Schema: schema,
			})

			c.Assert(err, qt.IsNil)
			c.Assert(slices.Contains(codesOf(findings), sqllint.RuleIndexNamesUnknownColumn), qt.Equals, test.missing,
				qt.Commentf("%v", findings))
		})
	}
}
