//go:build integration

package postgres_test

import (
	"fmt"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/planext"
	"ptah.run/engine/builtin"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/planner"
)

func TestPostgresLockPoliciesLive(t *testing.T) {
	c := qt.New(t)
	ctx := c.Context()
	f := prepareRoutineGrantFixture(c, ctx)
	table, view := f.schema+".items", f.schema+".totals"
	index := "CREATE UNIQUE INDEX totals_idx ON " + view + "(id)"
	grant := "GRANT SELECT ON " + view + " TO " + f.role
	f.exec(c, ctx, "CREATE TABLE "+table+"(id int)", "INSERT INTO "+table+" VALUES (1)", "CREATE MATERIALIZED VIEW "+view+" AS SELECT id FROM "+table, index, grant)
	desired, _, err := sqlschema.Read([]byte(fmt.Sprintf(`CREATE ROLE %s;
 CREATE TABLE %s(id int NOT NULL);
 CREATE MATERIALIZED VIEW %s AS SELECT id+1 AS id FROM %s;
 %s;
 %s;`, f.role, table, view, table, index, grant)), "postgres")
	c.Assert(err, qt.IsNil)
	diff := f.compare(c, ctx, &desired)
	statements, err := planner.GenerateSchemaDiffSQLStatementsWithOptions(ctx, must.Must(builtin.New()), diff, "postgres", planext.Options{OnlineAlter: true, MaterializedLockSafe: true, Statements: planext.StatementStyleExact})
	c.Assert(err, qt.IsNil)
	c.Assert(strings.Join(statements, "\n"), qt.Contains, "VALIDATE CONSTRAINT")
	c.Assert(strings.Join(statements, "\n"), qt.Contains, "DO $ptah$")
	f.exec(c, ctx, statements...)
	var id int
	var indexed, granted, required bool
	err = f.conn.QueryRowContext(ctx, "SELECT id,to_regclass($1) IS NOT NULL, has_table_privilege($2,$3,'SELECT'), (SELECT attnotnull FROM pg_attribute WHERE attrelid=$4::regclass AND attname='id') FROM "+view, f.schema+".totals_idx", f.role, view, table).Scan(&id, &indexed, &granted, &required)
	c.Assert(err, qt.IsNil)
	c.Assert(id, qt.Equals, 2)
	c.Assert(indexed, qt.IsTrue)
	c.Assert(granted, qt.IsTrue)
	c.Assert(required, qt.IsTrue)
}
