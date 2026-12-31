package synonymsource_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/feature/synonym"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/sqlschema"
)

func readSQL(c *qt.C, dialect, statements string) (schemamodel.Database, error) {
	c.Helper()
	db, _, err := sqlschema.ReadWith(c.Context(), []byte(statements), dialect, nil, sqlschema.Options{Owners: builtintest.Runtime().SQL()})
	return db, err
}

// TestSQL_ReadsEachDeclaration reads what `schema inspect --format sql` writes
// for an Oracle and a SQL Server synonym and the spellings a hand-written file
// uses: a schema, quoted parts, OR REPLACE on Oracle, and a target of several
// parts, a linked server's among them. Each part of the target is read as a
// token, so a comment between two parts is no part of the name, and the target
// is written as synonym.DeclaredTargetFor writes the parts. A part loses its
// quotes, except an Oracle one that no unquoted spelling reaches. A SQL Server
// name may hold @, # and $ after its first character.
func TestSQL_ReadsEachDeclaration(t *testing.T) {
	tests := []struct {
		name       string
		dialect    string
		statements string
		want       synonym.Synonym
	}{
		{name: "what schema inspect writes", dialect: "oracle", statements: "CREATE SYNONYM SYN_T1 FOR T1;",
			want: synonym.Synonym{Name: "SYN_T1", Target: "T1"}},
		{name: "a schema and a target in another schema", dialect: "oracle", statements: "CREATE SYNONYM app.accounts FOR crm.accounts;",
			want: synonym.Synonym{Schema: "app", Name: "accounts", Target: "crm.accounts"}},
		{name: "quoted parts", dialect: "oracle", statements: `CREATE OR REPLACE SYNONYM "Mixed" FOR "Crm"."Accounts";`,
			want: synonym.Synonym{Name: `"Mixed"`, Target: `"Crm"."Accounts"`}},
		{name: "quoted Oracle parts an unquoted spelling reaches", dialect: "oracle", statements: `CREATE SYNONYM "MIXED" FOR "CRM"."ACCOUNTS";`,
			want: synonym.Synonym{Name: "MIXED", Target: "CRM.ACCOUNTS"}},
		{name: "a quoted Oracle part holding a dot", dialect: "oracle", statements: `CREATE SYNONYM "s p" FOR crm."a.b";`,
			want: synonym.Synonym{Name: "s p", Target: `crm."a.b"`}},
		{name: "a bare Oracle name with a letter outside ASCII", dialect: "oracle", statements: "CREATE SYNONYM été FOR straße;",
			want: synonym.Synonym{Name: "ÉTÉ", Target: "STRAßE"}},
		{name: "quoted SQL Server parts", dialect: "sqlserver", statements: `CREATE SYNONYM [Mixed] FOR [Crm].[Accounts];`,
			want: synonym.Synonym{Name: "Mixed", Target: "Crm.Accounts"}},
		{name: "a target of one part with no semicolon", dialect: "oracle", statements: "CREATE SYNONYM nums FOR sys.odcinumberlist",
			want: synonym.Synonym{Name: "nums", Target: "sys.odcinumberlist"}},
		{name: "a comment after the target", dialect: "oracle", statements: "CREATE SYNONYM s FOR t1 -- the table\n;",
			want: synonym.Synonym{Name: "s", Target: "t1"}},
		{name: "what schema inspect writes on SQL Server", dialect: "sqlserver", statements: "CREATE SYNONYM [dbo].[s] FOR [sales].[orders];\nGO\n",
			want: synonym.Synonym{Schema: "dbo", Name: "s", Target: "sales.orders"}},
		{name: "SQL Server names without brackets", dialect: "sqlserver", statements: "CREATE SYNONYM dbo.s FOR sales.orders;",
			want: synonym.Synonym{Schema: "dbo", Name: "s", Target: "sales.orders"}},
		{name: "a SQL Server name holding a space and a bracket", dialect: "sqlserver", statements: "CREATE SYNONYM [my s]]] FOR dbo.t",
			want: synonym.Synonym{Name: "my s]", Target: "dbo.t"}},
		{name: "a SQL Server linked server with no database", dialect: "sqlserver", statements: "CREATE SYNONYM dbo.remote_t FOR [srv]..[dbo].[t];",
			want: synonym.Synonym{Schema: "dbo", Name: "remote_t", Target: "srv..dbo.t"}},
		{name: "a SQL Server database with the default schema", dialect: "sqlserver", statements: "CREATE SYNONYM dbo.s FOR sales..orders;",
			want: synonym.Synonym{Schema: "dbo", Name: "s", Target: "sales..orders"}},
		{name: "a block comment between two parts", dialect: "sqlserver", statements: "CREATE SYNONYM dbo.s1 FOR dbo./* c */t;",
			want: synonym.Synonym{Schema: "dbo", Name: "s1", Target: "dbo.t"}},
		{name: "a line comment between two parts", dialect: "sqlserver", statements: "CREATE SYNONYM dbo.s2 FOR dbo. -- note\nt;",
			want: synonym.Synonym{Schema: "dbo", Name: "s2", Target: "dbo.t"}},
		{name: "a comment between two Oracle parts", dialect: "oracle", statements: "CREATE SYNONYM s FOR crm./* c */accounts;",
			want: synonym.Synonym{Name: "s", Target: "crm.accounts"}},
		{name: "a quoted part holding a dot", dialect: "sqlserver", statements: "CREATE SYNONYM dbo.s FOR [a.b].t;",
			want: synonym.Synonym{Schema: "dbo", Name: "s", Target: "[a.b].t"}},
		{name: "a SQL Server name that begins with a space", dialect: "sqlserver", statements: "CREATE SYNONYM [dbo].[s] FOR [app].[ orders];",
			want: synonym.Synonym{Schema: "dbo", Name: "s", Target: "app.[ orders]"}},
		{name: "an Oracle name that ends with a space", dialect: "oracle", statements: `CREATE SYNONYM s FOR APP."ORDERS ";`,
			want: synonym.Synonym{Name: "s", Target: `APP."ORDERS "`}},
		{name: "a SQL Server name holding @, # and $", dialect: "sqlserver", statements: "CREATE SYNONYM dbo.s@1 FOR dbo.t@x#y$z;",
			want: synonym.Synonym{Schema: "dbo", Name: "s@1", Target: "dbo.t@x#y$z"}},
		{name: "a SQL Server name with a # before a digit", dialect: "sqlserver", statements: "CREATE SYNONYM dbo.s FOR dbo.t#1;",
			want: synonym.Synonym{Schema: "dbo", Name: "s", Target: "dbo.t#1"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			db, err := readSQL(c, test.dialect, test.statements)

			c.Assert(err, qt.IsNil)
			objects := must.Must(db.FeatureObjects.All())
			c.Assert(objects, qt.HasLen, 1)
			c.Assert(objects[0].Value, qt.DeepEquals, &synonym.DesiredSynonym{Synonym: test.want})
		})
	}
}

// TestSQL_ClaimsTheSynonymsOfTheSchema pins that a document declaring one
// synonym claims to describe every synonym of the schema, so the plan drops a
// synonym the database holds and the document leaves out, as it does for an
// HCL document.
func TestSQL_ClaimsTheSynonymsOfTheSchema(t *testing.T) {
	tests := []struct {
		dialect, statements string
	}{
		{dialect: "oracle", statements: "CREATE TABLE t1 (id NUMBER);"},
		{dialect: "sqlserver", statements: "CREATE TABLE t1 (id INT);"},
	}
	for _, test := range tests {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)

			db, err := readSQL(c, test.dialect, test.statements)

			c.Assert(err, qt.IsNil)
			absent := synonym.Synonym{Name: "absent"}.Ref()
			c.Assert(db.FeatureCoverage.Lookup(synonym.Kind, absent).State, qt.Equals, schemaext.Complete)
		})
	}
}

// TestSQL_FailurePath refuses what a declaration has no place for, a synonym
// through a database link, a statement the target refuses: SQL Server answers
// CREATE OR REPLACE SYNONYM with Msg 102, and a target that is no name of up to
// four parts. A word after the target is a statement that did not end, so it is
// refused rather than read as part of the target or dropped.
func TestSQL_FailurePath(t *testing.T) {
	tests := []struct {
		name, dialect, statements, want string
	}{
		{name: "a database link", dialect: "oracle", statements: "CREATE SYNONYM s FOR crm.accounts@remote;",
			want: `(?s).*a synonym through a database link is not read: a declaration has no place for the link.*`},
		{name: "no FOR", dialect: "oracle", statements: "CREATE SYNONYM s crm.accounts;", want: `(?s).*expected FOR, got crm.*`},
		{name: "no target", dialect: "oracle", statements: "CREATE SYNONYM s FOR;", want: `(?s).*expected the synonym's target.*`},
		{name: "a public synonym", dialect: "oracle", statements: "CREATE PUBLIC SYNONYM s FOR crm.accounts;", want: `(?s).*PUBLIC.*`},
		{name: "words after the target", dialect: "oracle", statements: "CREATE SYNONYM s FOR t1 extra junk;",
			want: `(?s).*expected the end of the statement after the synonym's target, got extra.*`},
		{name: "a query as the target", dialect: "oracle", statements: "CREATE SYNONYM s FOR (select 1 from dual);",
			want: `(?s).*expected the synonym's target, got \(.*`},
		{name: "a target of three parts", dialect: "oracle", statements: "CREATE SYNONYM s FOR a.b.c;",
			want: `(?s).*expected the end of the statement after the synonym's target, got \..*`},
		{name: "a schema without an object", dialect: "oracle", statements: "CREATE SYNONYM s FOR crm.;",
			want: `(?s).*expected the synonym's target after its schema, got .*`},
		{name: "a SQL Server target of five parts", dialect: "sqlserver", statements: "CREATE SYNONYM dbo.s FOR a.b.c.d.e;",
			want: `(?s).*expected the end of the statement after the synonym's target, got \..*`},
		{name: "words after a SQL Server target", dialect: "sqlserver", statements: "CREATE SYNONYM dbo.s FOR sales.orders extra;",
			want: `(?s).*expected the end of the statement after the synonym's target, got extra.*`},
		{name: "OR REPLACE on SQL Server", dialect: "sqlserver", statements: "CREATE OR REPLACE SYNONYM dbo.s FOR sales.orders;",
			want: `(?s).*sqlserver has no CREATE OR REPLACE SYNONYM \(Msg 102\); write CREATE SYNONYM: the document declares the synonym, ` +
				`and a plan drops and creates it where the database holds it with another target`},
		{name: "a statement after the target with no end", dialect: "sqlserver", statements: "CREATE SYNONYM dbo.s FOR dbo.t\nCREATE TABLE dbo.t2 (id INT)\n",
			want: `(?s).*expected the end of the statement after the synonym's target, got CREATE; end the statement with a semicolon or a GO line`},
		{name: "a word after an Oracle target", dialect: "oracle", statements: "CREATE SYNONYM s FOR crm.accounts extra;",
			want: `(?s).*expected the end of the statement after the synonym's target, got extra; end the statement with a semicolon`},
		{name: "a space before an @", dialect: "sqlserver", statements: "CREATE SYNONYM dbo.s FOR dbo.t @x;",
			want: `(?s).*expected the end of the statement after the synonym's target, got @.*`},
		{name: "a part that opens with an @", dialect: "sqlserver", statements: "CREATE SYNONYM dbo.s FOR dbo.@t;",
			want: `(?s).*expected the synonym's target after its schema, got @.*`},
		{name: "five parts", dialect: "sqlserver", statements: "CREATE SYNONYM dbo.s FOR a.b.c.d.e;",
			want: `(?s).*expected the end of the statement after the synonym's target, got \..*`},
		{name: "an Oracle target of three parts", dialect: "oracle", statements: "CREATE SYNONYM s FOR a.b.c;",
			want: `(?s).*expected the end of the statement after the synonym's target, got \..*`},
		{name: "an empty part on Oracle", dialect: "oracle", statements: "CREATE SYNONYM s FOR a..b;",
			want: `(?s).*expected the synonym's target after its schema, got \..*`},
		{name: "an empty object after four parts", dialect: "sqlserver", statements: "CREATE SYNONYM dbo.s FOR a...;",
			want: `(?s).*expected the synonym's target after its schema, got .*`},
		{name: "a dot after the last part", dialect: "sqlserver", statements: "CREATE SYNONYM dbo.s FOR dbo.;",
			want: `(?s).*expected the synonym's target after its schema, got .*`},
		{name: "no target on SQL Server", dialect: "sqlserver", statements: "CREATE SYNONYM dbo.s FOR;", want: `(?s).*expected the synonym's target.*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			db, err := readSQL(c, test.dialect, test.statements)

			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(db.FeatureObjects.Refs(), qt.HasLen, 0)
		})
	}
}

// TestSQL_EndsAStatementAtAGoLine reads the script SQL Server's own tools
// write, which ends each statement with a GO line and no semicolon. The
// synonym's statement ends at its GO line, so its target is dbo.t and each
// table after it is a table of the document. Without the GO line ending the
// statement, the target runs on to the end of the file and the plan drops
// every table after the synonym.
func TestSQL_EndsAStatementAtAGoLine(t *testing.T) {
	c := qt.New(t)

	db, err := readSQL(c, "sqlserver", "CREATE TABLE dbo.t (id INT)\nGO\nCREATE SYNONYM dbo.s FOR dbo.t\nGO\n"+
		"CREATE TABLE dbo.t2 (id INT)\nGO\nCREATE TABLE dbo.t3 (id INT)\nGO 2\n")

	c.Assert(err, qt.IsNil)
	tables := make([]string, 0, len(db.Tables))
	for _, table := range db.Tables {
		tables = append(tables, table.QualifiedName())
	}
	c.Assert(tables, qt.DeepEquals, []string{"dbo.t", "dbo.t2", "dbo.t3"})
	objects := must.Must(db.FeatureObjects.All())
	c.Assert(objects, qt.HasLen, 1)
	c.Assert(objects[0].Value, qt.DeepEquals, &synonym.DesiredSynonym{Synonym: synonym.Synonym{Schema: "dbo", Name: "s", Target: "dbo.t"}})
}
