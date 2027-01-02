//go:build integration

package dbschema_test

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/schemafile"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

func TestPostgresCompositeSQLKeepsExplicitRowSecurity(t *testing.T) {
	c := qt.New(t)
	conn, schema := newDocumentSchema(c, dbtarget.PostgreSQL)
	const orders = `CREATE TABLE %[1]s.orders (id int PRIMARY KEY, tenant int);`
	const auxiliary = `CREATE TABLE %[1]s.auxiliary (id int PRIMARY KEY);`
	_, err := conn.ExecContext(c.Context(), fmt.Sprintf(orders+auxiliary, schema))
	c.Assert(err, qt.IsNil)
	const security = `
ALTER TABLE %[1]s.orders ENABLE ROW LEVEL SECURITY;
ALTER TABLE %[1]s.orders FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_only ON %[1]s.orders USING (tenant = current_setting('app.tenant')::int);
`
	baseline := planDocument(c, conn, schema, map[string]string{"schema.sql": orders + auxiliary + security})
	directory := writeDocument(c, schema, map[string]string{
		"orders.sql": orders + security,
		"aux.dbml":   `Table %[1]s.auxiliary { id int [pk] }`,
	})
	runtime := builtintest.Runtime()
	composite, err := schemafile.LoadSources(c.Context(), []schemafile.Source{
		{URL: filepath.Join(directory, "orders.sql")}, {URL: filepath.Join(directory, "aux.dbml")},
	}, schemafile.Options{Dialect: "postgres", SQL: runtime.SQL()})
	c.Assert(err, qt.IsNil)
	planComposite := func() []string {
		c.Helper()
		live, err := dbschema.ReadSchemaWithSchemasContext(c.Context(), conn, []string{schema})
		c.Assert(err, qt.IsNil)
		diff, _, err := schemadiff.CompareWithDatabaseReportingUndecidedAdditions(c.Context(), conn, composite, live, nil, runtime)
		c.Assert(err, qt.IsNil)
		statements, err := planner.GenerateSchemaDiffSQLStatements(c.Context(), runtime, diff, "postgres")
		c.Assert(err, qt.IsNil)
		return statements
	}
	statements := planComposite()
	c.Assert(statements, qt.DeepEquals, baseline)
	c.Assert(strings.Join(statements, "\n"), qt.Contains, "ENABLE ROW LEVEL SECURITY")
	c.Assert(strings.Join(statements, "\n"), qt.Contains, "FORCE ROW LEVEL SECURITY")
	applyExclusionPlan(c, conn, statements)
	var enabled, forced bool
	err = conn.QueryRowContext(c.Context(), `SELECT relrowsecurity, relforcerowsecurity FROM pg_class WHERE oid = $1::regclass`, schema+".orders").Scan(&enabled, &forced)
	c.Assert(err, qt.IsNil)
	c.Assert(enabled && forced, qt.IsTrue)
	c.Assert(planComposite(), qt.HasLen, 0)
}

func TestPostgresPartitionBoundHandoversApplyInBothDirections(t *testing.T) {
	const parent = `CREATE TABLE %[1]s.p (n int) PARTITION BY RANGE (n); `
	const first = `CREATE TABLE %[1]s.p1 PARTITION OF %[1]s.p FOR VALUES FROM (1) TO (10); `
	const second = `CREATE TABLE %[1]s.p2 PARTITION OF %[1]s.p FOR VALUES FROM (10) TO (20); `
	const open = `CREATE TABLE %[1]s.p1 PARTITION OF %[1]s.p FOR VALUES FROM (1) TO (MAXVALUE); `
	const list = `CREATE TABLE %[1]s.p (n int) PARTITION BY LIST (n); `
	for _, test := range []struct{ name, before, after string }{
		{"split and merge", parent + open, parent + first + second},
		{"replace", parent + first, parent + strings.Replace(first, ".p1", ".p2", 1)},
		{"move a NULL list member", list + `CREATE TABLE %[1]s.p1 PARTITION OF %[1]s.p FOR VALUES IN (1, NULL);`,
			list + `CREATE TABLE %[1]s.p1 PARTITION OF %[1]s.p FOR VALUES IN (1); CREATE TABLE %[1]s.p2 PARTITION OF %[1]s.p FOR VALUES IN (2, NULL);`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn, schema := newDocumentSchema(c, dbtarget.PostgreSQL)
			_, err := conn.ExecContext(c.Context(), fmt.Sprintf(test.before, schema))
			c.Assert(err, qt.IsNil)
			for _, target := range []string{test.after, test.before} {
				files := map[string]string{"schema.sql": target}
				statements := planDocument(c, conn, schema, files)
				c.Assert(statements, qt.Not(qt.HasLen), 0)
				applyExclusionPlan(c, conn, statements)
				c.Assert(planDocument(c, conn, schema, files), qt.HasLen, 0)
			}
		})
	}
}

func TestPostgresSequenceKeepsItsValueAfterDroppingTheOwner(t *testing.T) {
	c := qt.New(t)
	conn, schema := newDocumentSchema(c, dbtarget.PostgreSQL)
	const before = `CREATE TABLE %[1]s.t (id int, n int); CREATE SEQUENCE %[1]s.s OWNED BY %[1]s.t.n; SELECT setval('%[1]s.s', 500);`
	_, err := conn.ExecContext(c.Context(), fmt.Sprintf(before, schema))
	c.Assert(err, qt.IsNil)
	files := map[string]string{"schema.sql": `CREATE TABLE %[1]s.t (id int); CREATE SEQUENCE %[1]s.s;`}
	statements := planDocument(c, conn, schema, files)
	c.Assert(strings.Join(statements, "\n"), qt.Contains, "OWNED BY NONE")
	applyExclusionPlan(c, conn, statements)
	var next int64
	err = conn.QueryRowContext(c.Context(), `SELECT nextval($1::regclass)`, schema+".s").Scan(&next)
	c.Assert(err, qt.IsNil)
	c.Assert(next, qt.Equals, int64(501))
	c.Assert(planDocument(c, conn, schema, files), qt.HasLen, 0)
}
