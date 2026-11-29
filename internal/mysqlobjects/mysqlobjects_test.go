package mysqlobjects_test

import (
	"database/sql/driver"
	"errors"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/mysqlname"
	"ptah.run/internal/mysqlobjects"
)

// The catalog queries [mysqlobjects.Read] sends.
const (
	viewsQuery    = "SELECT table_name FROM information_schema.tables WHERE table_schema = ? AND table_type = 'VIEW'"
	routinesQuery = "SELECT routine_name FROM information_schema.routines WHERE routine_schema = ?"
)

var triggersQuery = "SELECT event_object_table FROM information_schema.triggers WHERE " +
	mysqlname.SameDatabase("trigger_schema", "?")

// catalog answers each catalog query from answers, fails it with failures,
// and records the binds each query arrived with.
type catalog struct {
	answers  map[string][]string
	failures map[string]error
	binds    map[string][]any
}

func (k *catalog) query(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
	bound := make([]any, 0, len(args))
	for _, arg := range args {
		bound = append(bound, arg.Value)
	}
	k.binds[query] = bound
	rows := make([][]driver.Value, 0, len(k.answers[query]))
	for _, name := range k.answers[query] {
		rows = append(rows, []driver.Value{name})
	}
	return dbtest.QueryResult{Columns: []string{"name"}, Rows: rows}, k.failures[query]
}

// Read lists the views and triggered tables as relations and the routines,
// and binds the database once for each placeholder: the trigger read names it
// with mysqlname.SameDatabase, so it binds it mysqlname.Binds times. The fake
// refuses a query whose binds and placeholders differ in number, as
// go-sql-driver/mysql does with `sql: expected 3 arguments, got 2`.
func TestRead_HappyPath(t *testing.T) {
	c := qt.New(t)
	k := &catalog{
		answers: map[string][]string{
			viewsQuery:    {"order_totals"},
			triggersQuery: {"orders", "orders"},
			routinesQuery: {"audit"},
		},
		binds: make(map[string][]any),
	}
	db := dbtest.Open(c, k.query)

	got, err := mysqlobjects.Read(c.Context(), db.SQL, "shop")

	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.DeepEquals, mysqlobjects.Objects{
		Relations: []string{"order_totals", "orders", "orders"},
		Routines:  []string{"audit"},
	})
	c.Assert(k.binds, qt.DeepEquals, map[string][]any{
		viewsQuery:    {"shop"},
		triggersQuery: mysqlname.BindList("shop", 1),
		routinesQuery: {"shop"},
	})
	c.Assert(k.binds[triggersQuery], qt.HasLen, mysqlname.Binds)
}

// A catalog view that cannot be read fails the read and is named.
func TestRead_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		failing string
		wantErr string
	}{
		{name: "views", failing: viewsQuery, wantErr: "failed to inspect MySQL-family views: refused"},
		{name: "triggers", failing: triggersQuery, wantErr: "failed to inspect MySQL-family triggers: refused"},
		{name: "routines", failing: routinesQuery, wantErr: "failed to inspect MySQL-family routines: refused"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			k := &catalog{failures: map[string]error{test.failing: errors.New("refused")}, binds: make(map[string][]any)}
			db := dbtest.Open(c, k.query)

			got, err := mysqlobjects.Read(c.Context(), db.SQL, "shop")

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(got, qt.DeepEquals, mysqlobjects.Objects{})
		})
	}
}
