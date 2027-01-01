package query_test

import (
	"errors"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
	"ptah.run/core/query"
)

// rendered is one statement a caller renders for a dialect it was given.
type rendered struct {
	name    string
	render  func(dialect string) (string, []any, error)
	dialect string
}

func selecting(stmt *query.SelectStatement) func(string) (string, []any, error) {
	return func(dialect string) (string, []any, error) { return query.RenderSelect(stmt, dialect) }
}

func inserting(stmt *query.InsertStatement) func(string) (string, []any, error) {
	return func(dialect string) (string, []any, error) { return query.RenderInsert(stmt, dialect) }
}

func updating(dialect string) (string, []any, error) {
	return query.RenderUpdate(query.Update("t").Set("a", 1).Unconditional().Build(), dialect)
}

// updatingEveryRow has no WHERE clause and is not marked unconditional.
func updatingEveryRow(dialect string) (string, []any, error) {
	return query.RenderUpdate(query.Update("t").Set("a", 1).Build(), dialect)
}

func deleting(dialect string) (string, []any, error) {
	return query.RenderDelete(query.DeleteFrom("t").Unconditional().Build(), dialect)
}

// fullJoin joins on a condition, or on none where on is nil.
func fullJoin(on query.Expression) *query.SelectStatement {
	return query.Select("id").From("t").FullJoin("u", "", on).Build()
}

// TestRender_ErrorTypes tells a caller apart, without reading the text, a
// dialect the package does not know, a statement the dialect cannot express,
// and a malformed statement. The dialect of a join and of an UPDATE is checked
// before their parts, so one that is malformed too counts as unsupported.
func TestRender_ErrorTypes(t *testing.T) {
	on := query.Col("t", "id").EqCol(query.Col("u", "id"))
	row := func() *query.InsertBuilder { return query.InsertInto("t").Columns("id", "a").Values(1, 2) }
	for _, class := range []struct {
		name               string
		dialect, construct bool
		statements         []rendered
	}{
		{name: "an unknown dialect", dialect: true, statements: []rendered{
			{name: "SELECT", render: selecting(query.Select("id").From("t").Build()), dialect: "nope"},
			{name: "INSERT", render: inserting(row().Build()), dialect: "nope"},
			{name: "UPDATE", render: updating, dialect: "nope"},
			{name: "DELETE", render: deleting, dialect: "nope"},
		}},
		{name: "a construct the dialect cannot express", construct: true, statements: []rendered{
			{name: "FULL OUTER JOIN", render: selecting(fullJoin(on)), dialect: "mysql"},
			{name: "FULL OUTER JOIN without a condition on MySQL", render: selecting(fullJoin(nil)), dialect: "mysql"},
			{name: "FULL OUTER JOIN without a condition on SQLite", render: selecting(fullJoin(nil)), dialect: "sqlite"},
			{name: "UPDATE", render: updating, dialect: "clickhouse"},
			{name: "UPDATE without a WHERE clause", render: updatingEveryRow, dialect: "clickhouse"},
			{name: "ON CONFLICT on SQL Server", render: inserting(row().OnConflictDoUpdate([]string{"id"}, "a").Build()), dialect: "sqlserver"},
			{name: "ON CONFLICT on ClickHouse", render: inserting(row().OnConflictDoNothing().Build()), dialect: "clickhouse"},
			{name: "ON CONFLICT on Oracle", render: inserting(row().OnConflictDoNothing().Build()), dialect: "oracle"},
			{name: "a conflict target on MySQL", render: inserting(row().OnConflictDoUpdate([]string{"id"}, "a").Build()), dialect: "mysql"},
			{name: "no conflict target on PostgreSQL", render: inserting(row().OnConflictDoUpdate(nil, "a").Build()), dialect: "postgres"},
			{name: "UPSERT INTO", render: inserting(query.UpsertInto("t").Columns("id").Values(1).Build()), dialect: "postgres"},
			{name: "RETURNING", render: inserting(row().Returning("id").Build()), dialect: "mysql"},
		}},
		{name: "a malformed statement", statements: []rendered{
			{name: "a join without a condition", render: selecting(fullJoin(nil)), dialect: "postgres"},
			{name: "UPDATE without a WHERE clause", render: updatingEveryRow, dialect: "postgres"},
			{name: "no FROM table", render: selecting(query.Select("id").Build()), dialect: "postgres"},
			{name: "a row of another length", render: inserting(query.InsertInto("t").Columns("id", "a").Values(1).Build()), dialect: "sqlserver"},
			{name: "no statement", render: selecting(nil), dialect: "postgres"},
			{name: "no statement for an unknown dialect", render: selecting(nil), dialect: "nope"},
		}},
	} {
		for _, statement := range class.statements {
			t.Run(class.name+"/"+statement.name, func(t *testing.T) {
				c := qt.New(t)

				sql, args, err := statement.render(statement.dialect)

				c.Assert(err, qt.ErrorMatches, `query: .+`)
				c.Assert(errors.Is(err, ptaherr.ErrUnsupportedDialect), qt.Equals, class.dialect)
				c.Assert(errors.Is(err, ptaherr.ErrUnsupportedFeature), qt.Equals, class.construct)
				c.Assert(sql, qt.Equals, "")
				c.Assert(args, qt.IsNil)
			})
		}
	}
}

// TestRender_TypedErrorsNameTheirSubject carries what a caller reports beside
// the class: the dialect it asked for, and the construct that dialect lacks.
func TestRender_TypedErrorsNameTheirSubject(t *testing.T) {
	c := qt.New(t)

	_, _, err := deleting("nope")
	var render *ptaherr.RenderError
	c.Assert(err, qt.ErrorAs, &render)
	c.Assert(render.Dialect, qt.Equals, "nope")

	_, _, err = selecting(fullJoin(query.Col("t", "id").EqCol(query.Col("u", "id"))))("mariadb")
	var refused *ptaherr.CapabilityError
	c.Assert(err, qt.ErrorAs, &refused)
	c.Assert([]string{refused.Dialect, refused.Feature}, qt.DeepEquals, []string{"mariadb", "FULL OUTER JOIN"})
	c.Assert(err, qt.ErrorMatches, `query: mariadb does not support FULL OUTER JOIN`)
}
