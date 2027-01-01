//go:build integration

package integration_test

import (
	"regexp"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/dbtarget"
)

// TestOracleMaterializedViewConvergesE2E declares a table and a materialized
// view over it, applies them and applies them again. Oracle answers the query of
// a materialized view from ALL_MVIEWS, and a text that differs from the declared
// one is planned as a drop and a creation: each later apply would compute the
// stored rows again and lose the indexes and grants on the view. The storage
// table Oracle keeps under the view's name must not be read as a table either,
// or the next plan would drop it. The same goes for the index Oracle creates to
// refresh a view that groups its rows.
//
// The query then changes, and the same holds for the new one.
func TestOracleMaterializedViewConvergesE2E(t *testing.T) {
	const orders = "CREATE TABLE orders (id NUMBER(10) PRIMARY KEY, amount NUMBER(10) NOT NULL);\n"
	for _, test := range []struct {
		name, view, changed string
		// stored and storedChanged are the texts Oracle holds for the two.
		stored, storedChanged string
		// columns are the columns of the view, before and after the change.
		columns, columnsChanged []string
		// indexes are the ones the view has after the second apply of each
		// query: its own primary key, or Oracle's refresh index.
		indexes string
	}{
		{
			name: "a plain query", view: "SELECT id, amount FROM orders", changed: "SELECT id FROM orders WHERE amount > 10",
			stored: "SELECT id, amount FROM orders", storedChanged: "SELECT id FROM orders WHERE amount > 10",
			columns: []string{"AMOUNT", "ID"}, columnsChanged: []string{"ID"}, indexes: "1 primary key",
		},
		{
			name:          "an alias, lower-case keywords and a line break",
			view:          "select o.id as order_id,\n       sum(o.amount) as total\nfrom orders o\ngroup by o.id",
			changed:       "select o.id as order_id,\n       max(o.amount) as total,\n       count(*) as n\nfrom orders o\ngroup by o.id",
			stored:        "select o.id as order_id,\n       sum(o.amount) as total\nfrom orders o\ngroup by o.id",
			storedChanged: "select o.id as order_id,\n       max(o.amount) as total,\n       count(*) as n\nfrom orders o\ngroup by o.id",
			columns:       []string{"ORDER_ID", "TOTAL"}, columnsChanged: []string{"N", "ORDER_ID", "TOTAL"}, indexes: "1 I_SNAP$_ORDER_TOTALS",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			admin, err := dbschema.ConnectToDatabase(c.Context(), dbtarget.URL(c, dbtarget.OracleAdmin))
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() { dbschema.CloseAndWarn(admin) })
			_, target := oracleScratchAccount(c, c.Context(), admin, "mview")
			apply := func(query string) string {
				return runPtahNative(c, "schema", "apply", "--db-url", target, "--auto-approve",
					"--schema-file", writeSchemaSQL(c, orders+"CREATE MATERIALIZED VIEW order_totals AS "+query+";\n"))
			}
			held := func() [][]string {
				return catalogReadBack(c, target, []string{
					"SELECT query FROM user_mviews WHERE mview_name = 'ORDER_TOTALS'",
					"SELECT column_name FROM user_tab_columns WHERE table_name = 'ORDER_TOTALS'",
					"SELECT COUNT(*) || ' ' || MIN(CASE i.constraint_index WHEN 'YES' THEN 'primary key' ELSE i.index_name END) " +
						"FROM user_indexes i WHERE i.table_name = 'ORDER_TOTALS'",
				})
			}

			created, settled := apply(test.view), apply(test.view)
			first := held()
			changed, settledAgain := apply(test.changed), apply(test.changed)
			second := held()

			c.Assert(strings.Count(created, "CREATE MATERIALIZED VIEW"), qt.Equals, 1, qt.Commentf("%s", created))
			c.Assert(settled, qt.Contains, "Schema is synced, no changes to be made.")
			c.Assert(first, qt.DeepEquals, [][]string{{test.stored}, test.columns, {test.indexes}})
			c.Assert(changed, qt.Contains, "DROP MATERIALIZED VIEW")
			c.Assert(strings.Count(changed, "CREATE MATERIALIZED VIEW"), qt.Equals, 1, qt.Commentf("%s", changed))
			c.Assert(settledAgain, qt.Contains, "Schema is synced, no changes to be made.")
			c.Assert(second, qt.DeepEquals, [][]string{{test.storedChanged}, test.columnsChanged, {test.indexes}})
		})
	}
}

// TestOracleMaterializedViewKeepsADeclaredIndexBesideTheRefreshIndexE2E applies
// views that group their rows twice. Oracle creates a refresh index for each,
// and the read leaves out that index alone: an index the schema declares on a
// view is read and planned once, also when its name begins as Oracle's does.
// Oracle cuts a long name after 116 bytes, which two of the views share, so the
// second one's index ends in a number. The index I_SNAP$_TAKEN on a table takes
// the name Oracle would give the index of the view TAKEN.
func TestOracleMaterializedViewKeepsADeclaredIndexBesideTheRefreshIndexE2E(t *testing.T) {
	c := qt.New(t)
	admin := connectDevDialect(c, dbtarget.URL(c, dbtarget.OracleAdmin))
	_, target := oracleScratchAccount(c, c.Context(), admin, "mvindex")
	long := strings.Repeat("LONG_NAME_", 12)
	tables := "CREATE TABLE orders (id NUMBER(10) PRIMARY KEY, amount NUMBER(10) NOT NULL, region NUMBER(10));\n" +
		"CREATE INDEX I_SNAP$_TAKEN ON orders (region);\n"
	schema := tables
	for _, view := range []string{"order_totals", "taken", long, long + "B"} {
		schema += "CREATE MATERIALIZED VIEW " + view + " AS SELECT region, COUNT(*) AS n FROM orders GROUP BY region;\n"
	}
	schema += "CREATE UNIQUE INDEX I_SNAP$_MINE ON order_totals (region, n);\nCREATE INDEX I_SNAP$_ORDER_TOTALS_N ON order_totals (n);\n"
	apply := func(schema string) string {
		return runPtahNative(c, "schema", "apply", "--db-url", target, "--auto-approve", "--schema-file", writeSchemaSQL(c, schema))
	}

	apply(tables)
	created, settled := apply(schema), apply(schema)
	read := runPtahNative(c, "db", "read", "--db-url", target)

	c.Assert(strings.Count(created, "CREATE MATERIALIZED VIEW"), qt.Equals, 4, qt.Commentf("%s", created))
	c.Assert(settled, qt.Contains, "Schema is synced, no changes to be made.")
	c.Assert(catalogReadBack(c, target, []string{"SELECT index_name FROM user_indexes WHERE index_name LIKE 'I#_SNAP$#_%' ESCAPE '#'"}), qt.DeepEquals, [][]string{{
		"I_SNAP$_" + long[:116], "I_SNAP$_" + long[:116] + "1", "I_SNAP$_MINE", "I_SNAP$_ORDER_TOTALS", "I_SNAP$_ORDER_TOTALS_N", "I_SNAP$_TAKEN", "I_SNAP$_TAKEN1",
	}})
	c.Assert(regexp.MustCompile(`I_SNAP\$_\w+`).FindAllString(read, -1), qt.ContentEquals, []string{"I_SNAP$_MINE", "I_SNAP$_ORDER_TOTALS_N", "I_SNAP$_TAKEN"})
}
