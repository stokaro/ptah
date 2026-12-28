//go:build integration

package integration_test

import (
	"database/sql"
	"testing"

	qt "github.com/frankban/quicktest"
	_ "modernc.org/sqlite" // registers the SQLite driver for database/sql

	"ptah.run/core/query"
)

func TestOracleQueryBuilderMultipleRowsAndRemainder(t *testing.T) {
	c := qt.New(t)
	ctx := t.Context()
	const table = "ptah_query_builder"
	db := openOracleDeclaredRows(c, ctx, table)
	_, err := db.ExecContext(ctx, "CREATE TABLE "+table+" (id NUMBER PRIMARY KEY)")
	c.Assert(err, qt.IsNil)
	insert, args, err := query.RenderInsert(query.InsertInto(table).Columns("id").Values(1).Values(2).Build(), "oracle")
	c.Assert(err, qt.IsNil)
	_, err = db.ExecContext(ctx, insert, args...)
	c.Assert(err, qt.IsNil)
	stmt := query.Select().From(table).Exprs(query.Mod(query.ColExpr("id"), query.Value(2))).OrderBy(query.Asc("id"))
	selectSQL, args, err := query.RenderSelect(stmt.Build(), "oracle")
	c.Assert(err, qt.IsNil)
	rows, err := db.QueryContext(ctx, selectSQL, args...)
	c.Assert(err, qt.IsNil)
	defer rows.Close()
	var got []int
	for rows.Next() {
		var remainder int
		c.Assert(rows.Scan(&remainder), qt.IsNil)
		got = append(got, remainder)
	}
	c.Assert(rows.Err(), qt.IsNil)
	c.Assert(got, qt.DeepEquals, []int{1, 0})
}

func TestSQLiteQueryBuilderQualifiedPredicates(t *testing.T) {
	c := qt.New(t)
	db, err := sql.Open("sqlite", ":memory:")
	c.Assert(err, qt.IsNil)
	defer db.Close()
	ctx := t.Context()
	conn, err := db.Conn(ctx)
	c.Assert(err, qt.IsNil)
	defer conn.Close()
	_, err = conn.ExecContext(ctx, "CREATE TABLE main.t (a INTEGER)")
	c.Assert(err, qt.IsNil)
	insert, args, err := query.RenderInsert(query.InsertInto("t").InSchema("main").Columns("a").Values(1).Build(), "sqlite")
	c.Assert(err, qt.IsNil)
	_, err = conn.ExecContext(ctx, insert, args...)
	c.Assert(err, qt.IsNil)
	score := query.Add(query.Eq("a", 1), query.Value(1))
	inverse := query.Add(query.Not(query.Eq("a", 1)), query.Value(1))
	stmt := query.Select().FromSchema("main", "t").Exprs(score, inverse)
	selectSQL, args, err := query.RenderSelect(stmt.Build(), "sqlite")
	c.Assert(err, qt.IsNil)
	var first, second int
	c.Assert(conn.QueryRowContext(ctx, selectSQL, args...).Scan(&first, &second), qt.IsNil)
	c.Assert(first, qt.Equals, 2)
	c.Assert(second, qt.Equals, 1)
}
