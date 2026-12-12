package dbexprprobe_test

import (
	"context"
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/internal/dbexprprobe"
	"ptah.run/internal/dbschema/dbtest"
)

// sqlServerScriptedSession is [scriptedSession] on a SQL Server server.
type sqlServerScriptedSession struct{ scriptedSession }

func (sqlServerScriptedSession) Info() catalog.ServerInfo {
	return catalog.ServerInfo{Dialect: platform.SQLServer}
}

// TestResolveCheckExpressions_SQLServerProbeNamesNoConstraint records the
// statements the SQL Server CHECK probe sends. The probe table's CHECK is
// left for the server to name, and the read back takes no shared locks. A
// constraint keeps the name it is written with in tempdb, which every
// database on the server shares, and a lock-taking read of tempdb's catalog
// waits on every other session's uncommitted temporary tables, so two Ptah
// runs comparing two databases at once waited on each other or deadlocked
// (stokaro/ptah#7392).
func TestResolveCheckExpressions_SQLServerProbeNamesNoConstraint(t *testing.T) {
	c := qt.New(t)
	var creates, reads []string
	db := dbtest.OpenWithExec(c,
		func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
			reads = append(reads, query)
			return dbtest.QueryResult{Columns: []string{"definition"}, Rows: [][]driver.Value{{"([amount]>(0))"}}}, nil
		},
		func(query string, _ []driver.NamedValue) (driver.Result, error) {
			creates = append(creates, query)
			return driver.RowsAffected(0), nil
		})

	got, err := dbexprprobe.ResolveCheckExpressions(context.Background(), sqlServerScriptedSession{scriptedSession{db: db.SQL}},
		[]dbexprprobe.CheckExpressionProbe{{Key: "k", Table: "t", Columns: liveColumns, Expression: "amount > 0", Object: "CHECK ck on t"}})

	c.Assert(err, qt.IsNil)
	c.Assert(got["k"].Expression, qt.Equals, "([amount]>(0))")
	c.Assert(strings.Join(creates, "\n"), qt.Contains, "CREATE TABLE #ptah_check_probe_0 ([amount] int, CHECK (amount > 0\n))")
	c.Assert(strings.Join(creates, "\n"), qt.Not(qt.Contains), "CONSTRAINT")
	c.Assert(strings.Join(reads, "\n"), qt.Contains, "FROM tempdb.sys.check_constraints c WITH (NOLOCK)")
}
