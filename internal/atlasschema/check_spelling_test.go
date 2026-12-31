package atlasschema_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"
	mysqldriver "github.com/go-sql-driver/mysql"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/mysqlname"
)

// checkOnOldServer declares a table with a CHECK, and the comparison that
// creates it.
func checkOnOldServer() (*schemamodel.Database, *difftypes.SchemaDiff) {
	table := schemamodel.Table{Name: "t", StructName: "T"}
	fields := []schemamodel.Field{{Name: "a", Type: "int", StructName: "T", Nullable: true}}
	checks := []schemamodel.Constraint{{Name: "ck", Type: "CHECK", Table: "t", StructName: "T", CheckExpression: "a > 0"}}
	return &schemamodel.Database{Tables: []schemamodel.Table{table}, Fields: fields, Constraints: checks},
		&difftypes.SchemaDiff{TablesAdded: difftypes.TableChanges{{Name: "t", Table: table, Fields: fields, Constraints: checks}}}
}

// scriptedConnector opens the connections of a scripted database for a pool of
// the MySQL driver, which is the driver Ptah reads the MySQL family with.
type scriptedConnector struct{ database *dbtest.DB }

func (s scriptedConnector) Connect(context.Context) (driver.Conn, error) {
	return s.database.SQL.Driver().Open("")
}

func (scriptedConnector) Driver() driver.Driver { return &mysqldriver.MySQLDriver{} }

// devServerOf connects to a scripted dev server that reports version as its
// VERSION(). It answers no other question, and takes no statement.
func devServerOf(c *qt.C, dialect, version string) (*dbschema.DatabaseConnection, *dbtest.DB) {
	c.Helper()
	server := dbtest.Open(c, func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		switch {
		case strings.Contains(strings.ToUpper(query), "SELECT VERSION()"):
			return dbtest.QueryResult{Columns: []string{"VERSION()"}, Rows: [][]driver.Value{{version}}}, nil
		case strings.Contains(query, "SELECT DATABASE()"):
			return dbtest.QueryResult{Columns: []string{"DATABASE()"}, Rows: [][]driver.Value{{"dev"}}}, nil
		case strings.TrimSpace(query) == mysqlname.FoldsNamesQuery:
			return dbtest.QueryResult{Columns: []string{"folds"}, Rows: [][]driver.Value{{int64(0)}}}, nil
		case strings.Contains(query, "@@SESSION.sql_mode"):
			return dbtest.QueryResult{Columns: []string{"sql_mode"}, Rows: [][]driver.Value{{""}}}, nil
		case strings.Contains(query, "@@character_set_connection"):
			return dbtest.QueryResult{Columns: []string{"charset", "collation"}, Rows: [][]driver.Value{{"utf8mb4", "utf8mb4_general_ci"}}}, nil
		}
		return dbtest.QueryResult{}, nil
	})
	pool := sql.OpenDB(scriptedConnector{database: server})
	c.Cleanup(func() { c.Check(pool.Close(), qt.IsNil) })
	conn, err := dbschema.ConnectWithPool(c.Context(), pool, dialect)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(conn.Close(), qt.IsNil) })
	return conn, server
}

// TestDevCheckSpellings_AServerThatDiscardsChecks_HappyPath asks for the
// spelling of a CHECK on a dev server that parses a CHECK and keeps none.
// Nothing is created there, and the plan keeps the declared text.
func TestDevCheckSpellings_AServerThatDiscardsChecks_HappyPath(t *testing.T) {
	tests := []struct{ dialect, version string }{
		{dialect: platform.MySQL, version: "5.7.44"},
		{dialect: platform.MySQL, version: "8.0.15"},
		{dialect: platform.MariaDB, version: "10.1.48-MariaDB"},
	}
	for _, test := range tests {
		t.Run(test.dialect+"/"+test.version, func(t *testing.T) {
			c := qt.New(t)
			conn, server := devServerOf(c, test.dialect, test.version)
			desired, diff := checkOnOldServer()
			asked := server.QueryCount()

			spellings, err := atlasschema.DevCheckSpellings(c.Context(), must.Must(builtin.New()), conn, desired, diff, nil)

			c.Assert(err, qt.IsNil)
			c.Assert(server.QueryCount(), qt.Equals, asked)
			c.Assert(server.ExecCount(), qt.Equals, 0)
			spellings.Respell(diff)
			c.Assert(diff.TablesAdded[0].Constraints[0].CheckExpression, qt.Equals, "a > 0")
		})
	}
}

// TestDevCheckSpellings_AServerThatEnforcesChecks_FailurePath asks a server
// that enforces a CHECK, and reports no answer as an error rather than as a
// server that has none.
func TestDevCheckSpellings_AServerThatEnforcesChecks_FailurePath(t *testing.T) {
	tests := []struct{ dialect, version string }{
		{dialect: platform.MySQL, version: "8.0.16"},
		{dialect: platform.MariaDB, version: "10.11.8-MariaDB"},
	}
	for _, test := range tests {
		t.Run(test.dialect+"/"+test.version, func(t *testing.T) {
			c := qt.New(t)
			conn, server := devServerOf(c, test.dialect, test.version)
			desired, diff := checkOnOldServer()
			asked := server.QueryCount()

			_, err := atlasschema.DevCheckSpellings(c.Context(), must.Must(builtin.New()), conn, desired, diff, nil)

			c.Assert(err, qt.ErrorMatches, `(?s)read CHECK expressions on dev database: .*`)
			c.Assert(server.QueryCount() > asked, qt.IsTrue)
		})
	}
}
