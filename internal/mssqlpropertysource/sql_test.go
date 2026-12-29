package mssqlpropertysource_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/mssql/mssqlproperty"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/sqlschema"
)

func readSQL(c *qt.C, statements string) (schemamodel.Database, error) {
	c.Helper()
	db, _, err := sqlschema.ReadWith(c.Context(), []byte(statements), "sqlserver", nil, sqlschema.Options{Owners: builtintest.Runtime().SQL()})
	return db, err
}

// TestSQL_HappyPath reads what `schema inspect --format sql` writes for a
// property at each of the four addresses, and the spellings a hand-written
// file uses: arguments in another order, a level type in lower case, a string
// without N, a doubled quote and an empty value.
func TestSQL_HappyPath(t *testing.T) {
	tests := []struct {
		name       string
		statements string
		want       mssqlproperty.Property
	}{
		{name: "a table property as schema inspect writes it",
			statements: "CREATE TABLE dbo.t (id INT);\nGO\nEXEC sp_addextendedproperty @name = N'owner', @value = N'team', " +
				"@level0type = N'SCHEMA', @level0name = N'dbo', @level1type = N'TABLE', @level1name = N't';\nGO\n",
			want: mssqlproperty.Property{Schema: "dbo", Table: "t", Name: "owner", Value: "team"}},
		{name: "a column property",
			statements: "CREATE TABLE dbo.t (id INT);\nEXEC sp_addextendedproperty @name = N'classification', @value = N'pii', " +
				"@level0type = N'SCHEMA', @level0name = N'dbo', @level1type = N'TABLE', @level1name = N't', @level2type = N'COLUMN', @level2name = N'id';",
			want: mssqlproperty.Property{Schema: "dbo", Table: "t", Column: "id", Name: "classification", Value: "pii"}},
		{name: "a schema property",
			statements: "EXEC sp_addextendedproperty @name = N'tier', @value = N'gold', @level0type = N'SCHEMA', @level0name = N'dbo';",
			want:       mssqlproperty.Property{Schema: "dbo", Name: "tier", Value: "gold"}},
		{name: "a database property",
			statements: "EXEC sp_addextendedproperty @name = N'deployment_tier', @value = N'production';",
			want:       mssqlproperty.Property{Name: "deployment_tier", Value: "production"}},
		{name: "arguments in another order and a lower-case level type",
			statements: "exec SP_ADDEXTENDEDPROPERTY @Level0Name = N'dbo', @level0type = N'schema', @VALUE = N'gold', @name = N'tier'",
			want:       mssqlproperty.Property{Schema: "dbo", Name: "tier", Value: "gold"}},
		{name: "a string without N, a doubled quote and a comment between two arguments",
			statements: "EXEC sp_addextendedproperty @name = 'note', /* the value */ @value = N'it''s';",
			want:       mssqlproperty.Property{Name: "note", Value: "it's"}},
		{name: "an empty value",
			statements: "EXEC sp_addextendedproperty @name = N'flag', @value = N'';",
			want:       mssqlproperty.Property{Name: "flag", Value: ""}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			db, err := readSQL(c, test.statements)

			c.Assert(err, qt.IsNil)
			objects := must.Must(db.FeatureObjects.All())
			c.Assert(objects, qt.HasLen, 1)
			c.Assert(objects[0].Value, qt.DeepEquals, &mssqlproperty.DesiredProperty{Property: test.want})
			c.Assert(objects[0].Targets, qt.DeepEquals, []string{"sqlserver"})
		})
	}
}

// TestSQL_HandsTheCommentToTheSharedGrammar pins the split between the two
// readers: a call that names MS_Description is the comment of the object it
// addresses, which the shared grammar reads, and declares no extended
// property.
func TestSQL_HandsTheCommentToTheSharedGrammar(t *testing.T) {
	c := qt.New(t)

	db, err := readSQL(c, "CREATE TABLE dbo.t (id INT);\nEXEC sp_addextendedproperty @name = N'MS_Description', @value = N'the table', "+
		"@level0type = N'SCHEMA', @level0name = N'dbo', @level1type = N'TABLE', @level1name = N't';")

	c.Assert(err, qt.IsNil)
	c.Assert(db.Tables, qt.HasLen, 1)
	c.Assert(db.Tables[0].Comment, qt.Equals, "the table")
	c.Assert(must.Must(db.FeatureObjects.All()), qt.HasLen, 0)
}

// TestSQL_ClaimsThePropertiesOfTheDatabase pins that a SQL Server document
// that declares an extended property claims to describe every one, so the
// plan drops a property the database holds and the document leaves out, as
// it does for an HCL document.
func TestSQL_ClaimsThePropertiesOfTheDatabase(t *testing.T) {
	c := qt.New(t)

	db, err := readSQL(c, "CREATE TABLE dbo.t (id INT);\nEXEC sp_addextendedproperty @name = N'owner', @value = N'team', "+
		"@level0type = N'SCHEMA', @level0name = N'dbo', @level1type = N'TABLE', @level1name = N't';")

	c.Assert(err, qt.IsNil)
	absent := mssqlproperty.Property{Schema: "dbo", Table: "t", Name: "absent"}.Ref()
	c.Assert(db.FeatureCoverage.Lookup(mssqlproperty.Kind, absent).State, qt.Equals, schemaext.Complete)
}

// TestSQL_ClaimsNothingWithoutAProperty pins that a SQL Server document that
// declares no extended property, or only comments, claims nothing about
// them, so the plan leaves the properties the database holds alone.
func TestSQL_ClaimsNothingWithoutAProperty(t *testing.T) {
	for _, test := range []struct {
		name       string
		statements string
	}{
		{name: "no call", statements: "CREATE TABLE dbo.t (id INT);"},
		{name: "a comment only", statements: "CREATE TABLE dbo.t (id INT);\nEXEC sp_addextendedproperty @name = N'MS_Description', @value = N'the table', " +
			"@level0type = N'SCHEMA', @level0name = N'dbo', @level1type = N'TABLE', @level1name = N't';"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			db, err := readSQL(c, test.statements)

			c.Assert(err, qt.IsNil)
			absent := mssqlproperty.Property{Schema: "dbo", Table: "t", Name: "absent"}.Ref()
			c.Assert(db.FeatureCoverage.Lookup(mssqlproperty.Kind, absent).State, qt.Equals, schemaext.Uninspected)
		})
	}
}

// TestSQL_FailurePath refuses a call the owner cannot hold or the server
// refuses: an argument passed by position, twice or under a name the
// procedure does not declare, a value that is no string or is absent, a level
// without the one above it, half a level, and an address on an object other
// than a table. A call naming MS_Description in another case is handed to the
// shared grammar, which reads only the exact spelling, so it stays refused
// rather than read as a property the comment owns. Two calls adding one
// property with the same spelling are refused too. Names that differ only by
// case may be distinct under a case-sensitive database collation.
func TestSQL_FailurePath(t *testing.T) {
	tests := []struct {
		name, statements, want string
	}{
		{name: "an argument by position", statements: "EXEC sp_addextendedproperty N'owner', N'team';",
			want: `(?s).*expected an argument of sp_addextendedproperty passed by name, such as @name = N'...', got N.*`},
		{name: "an argument twice", statements: "EXEC sp_addextendedproperty @name = N'a', @name = N'b', @value = N'x';",
			want: `(?s).*sp_addextendedproperty is passed @name twice.*`},
		{name: "an unknown parameter", statements: "EXEC sp_addextendedproperty @name = N'a', @value = N'x', @level3type = N'X';",
			want: `(?s).*sp_addextendedproperty has no parameter @level3type.*`},
		{name: "a value that is no string", statements: "EXEC sp_addextendedproperty @name = N'a', @value = 42;",
			want: `(?s).*@value of sp_addextendedproperty is 42, not a string literal.*`},
		{name: "no value", statements: "EXEC sp_addextendedproperty @name = N'a';",
			want: `(?s).*extended property "a" passes no @value, which stores NULL.*`},
		{name: "no name", statements: "EXEC sp_addextendedproperty @value = N'x';",
			want: `(?s).*sp_addextendedproperty needs @name.*`},
		{name: "a table with no schema", statements: "EXEC sp_addextendedproperty @name = N'a', @value = N'x', @level1type = N'TABLE', @level1name = N't';",
			want: `(?s).*extended property "a" passes @level1type and no level 0; SQL Server has no level 1 without a level 0.*`},
		{name: "a type with no name", statements: "EXEC sp_addextendedproperty @name = N'a', @value = N'x', @level0type = N'SCHEMA';",
			want: `(?s).*extended property "a" passes one of @level0type and @level0name without the other.*`},
		{name: "a view", statements: "EXEC sp_addextendedproperty @name = N'a', @value = N'x', @level0type = N'SCHEMA', @level0name = N'dbo', " +
			"@level1type = N'VIEW', @level1name = N'v';",
			want: `(?s).*an extended property on a VIEW at level 1 is not read.*`},
		{name: "an index", statements: "EXEC sp_addextendedproperty @name = N'a', @value = N'x', @level0type = N'SCHEMA', @level0name = N'dbo', " +
			"@level1type = N'TABLE', @level1name = N't', @level2type = N'INDEX', @level2name = N'ix';",
			want: `(?s).*an extended property on a INDEX at level 2 is not read.*`},
		{name: "a word after the last argument", statements: "EXEC sp_addextendedproperty @name = N'a', @value = N'x' SELECT 1;",
			want: `(?s).*expected a comma or the end of the statement after an argument of sp_addextendedproperty, got SELECT.*`},
		{name: "MS_Description in another case", statements: "CREATE TABLE dbo.t (id INT);\nEXEC sp_addextendedproperty @name = N'ms_description', " +
			"@value = N'x', @level0type = N'SCHEMA', @level0name = N'dbo', @level1type = N'TABLE', @level1name = N't';",
			want: `(?s).*unsupported SQL statement: EXEC.*`},
		{name: "one property added twice", statements: "EXEC sp_addextendedproperty @name = N'a', @value = N'x';\n" +
			"EXEC sp_addextendedproperty @name = N'a', @value = N'y';",
			want: `(?s).*duplicate.*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			db, err := readSQL(c, test.statements)

			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(db.Tables, qt.HasLen, 0)
		})
	}
}

func TestSQLQualifiedProcedure(t *testing.T) {
	for _, call := range []string{"EXEC sys.sp_addextendedproperty", "EXECUTE sp_addextendedproperty", "EXECUTE sys.sp_addextendedproperty"} {
		t.Run(call, func(t *testing.T) {
			c := qt.New(t)
			db, err := readSQL(c, "CREATE TABLE dbo.t (id INT);\nGO\n"+call+" @name=N'MS_Description', @value=N'hello', @level0type=N'SCHEMA',@level0name=N'dbo',@level1type=N'TABLE',@level1name=N't'\nGO\n"+call+" @name=N'owner',@value=N'team'\nGO\n")
			c.Assert(err, qt.IsNil)
			c.Assert(db.Tables[0].Comment, qt.Equals, "hello")
			objects := must.Must(db.FeatureObjects.All())
			c.Assert(objects, qt.HasLen, 1)
			c.Assert(objects[0].Value, qt.DeepEquals, &mssqlproperty.DesiredProperty{Property: mssqlproperty.Property{Name: "owner", Value: "team"}})
		})
	}
}
