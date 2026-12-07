//go:build integration

package statementreading_test

import (
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/sqlschema"
)

// TestASchemaReadOfAnIndexOnAViewIsRefusedWhereTheServerRefusesIt runs a CREATE
// INDEX on a view on each real server and through the schema reader. The
// server decides: the reader reads the script where the server takes it and
// refuses it where the server refuses it. Read as an index of a table nothing
// declares, the script plans an index the server refuses at apply time, after
// it created the view.
func TestASchemaReadOfAnIndexOnAViewIsRefusedWhereTheServerRefusesIt(t *testing.T) {
	for _, e := range engines() {
		t.Run(e.dialect, func(t *testing.T) {
			c := qt.New(t)
			conn := connect(c, e)
			stamp := suffix()
			names := strings.NewReplacer("{t}", "t_"+stamp, "{v}", "v_"+stamp, "{i}", "i_"+stamp)
			script := []string{
				names.Replace(e.table),
				names.Replace("CREATE VIEW {v} AS SELECT id FROM {t}"),
				names.Replace("CREATE INDEX {i} ON {v} (id)"),
			}
			c.Cleanup(func() {
				runCleanup(c, conn, []string{names.Replace("DROP VIEW IF EXISTS {v}"), names.Replace("DROP TABLE IF EXISTS {t}")})
			})

			serverTook := runsWhole(c, conn, script)

			_, err := readStatements(c, e.dialect, script)
			c.Assert(err == nil, qt.Equals, serverTook, qt.Commentf("%s: %v", strings.Join(script, "; "), err))
		})
	}
}

// sqliteIndexScripts are what a SQLite schema file may do with an index, each
// ending where the compiled-in engine says it ends. {t} is a table with a
// column a.
var sqliteIndexScripts = []struct {
	name       string
	statements []string
}{
	{name: "DROP INDEX in another case", statements: []string{"CREATE INDEX ix ON {t} (a)", "DROP INDEX IX"}},
	{name: "DROP INDEX of a quoted name in another case", statements: []string{`CREATE INDEX "Ix" ON {t} (a)`, `DROP INDEX main."iX"`}},
	{name: "DROP INDEX of a non-ASCII letter in another case", statements: []string{`CREATE INDEX "Ärger" ON {t} (a)`, `DROP INDEX "ärger"`}},
	{name: "DROP INDEX of one of two", statements: []string{"CREATE INDEX ix ON {t} (a)", "CREATE INDEX iy ON {t} (id, a)", "DROP INDEX Ix"}},
}

// TestASchemaReadOfASQLiteIndexEndsWhereTheEngineDoes runs one script on the
// compiled-in SQLite engine and through the schema reader. The engine decides:
// where it refuses a statement the reader refuses the script, and where it
// takes them all the reader ends with the indexes the engine's catalog lists.
func TestASchemaReadOfASQLiteIndexEndsWhereTheEngineDoes(t *testing.T) {
	sqlite := engines()[slices.IndexFunc(engines(), func(e engine) bool { return e.dialect == platform.SQLite })]
	for _, script := range sqliteIndexScripts {
		t.Run(script.name, func(t *testing.T) {
			c := qt.New(t)
			conn := connect(c, sqlite)
			statements := []string{"CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER)"}
			for _, statement := range script.statements {
				statements = append(statements, strings.ReplaceAll(statement, "{t}", "t"))
			}

			want := indexesTheEngineEndsWith(c, conn, statements)

			got := indexesTheReaderEndsWith(c, statements)
			c.Assert(got, qt.DeepEquals, want)
		})
	}
}

// runsWhole runs the statements in order and reports whether the server took
// every one of them.
func runsWhole(c *qt.C, conn *dbschema.DatabaseConnection, statements []string) bool {
	c.Helper()
	for _, statement := range statements {
		if _, err := conn.ExecContext(c.Context(), statement); err != nil {
			return false
		}
	}
	return true
}

// indexesTheEngineEndsWith runs the statements on SQLite and lists the indexes
// its catalog holds. It returns nil where the engine refuses one.
func indexesTheEngineEndsWith(c *qt.C, conn *dbschema.DatabaseConnection, statements []string) []string {
	c.Helper()
	if !runsWhole(c, conn, statements) {
		return nil
	}
	rows, err := conn.QueryContext(c.Context(), "SELECT name FROM sqlite_master WHERE type = 'index' AND name NOT LIKE 'sqlite_%'")
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(rows.Close(), qt.IsNil) }()
	names := make([]string, 0)
	for rows.Next() {
		var name string
		c.Assert(rows.Scan(&name), qt.IsNil)
		names = append(names, name)
	}
	c.Assert(rows.Err(), qt.IsNil)
	slices.Sort(names)
	return names
}

// indexesTheReaderEndsWith reads the statements as one SQLite schema file. It
// returns nil where the read refuses them.
func indexesTheReaderEndsWith(c *qt.C, statements []string) []string {
	c.Helper()
	database, err := readStatements(c, platform.SQLite, statements)
	if err != nil {
		return nil
	}
	names := make([]string, 0)
	for _, index := range database.Indexes {
		names = append(names, index.Name)
	}
	slices.Sort(names)
	return names
}

// readStatements reads the statements as one schema file of dialect.
func readStatements(c *qt.C, dialect string, statements []string) (schemamodel.Database, error) {
	c.Helper()
	database, _, err := sqlschema.ReadWith(c.Context(), []byte(strings.Join(statements, ";\n")+";"), dialect, nil, sqlschema.Options{
		Owners: builtintest.Runtime().SQL(),
	})
	return database, err
}
