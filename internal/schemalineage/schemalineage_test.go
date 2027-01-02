package schemalineage_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemalineage"
)

// Column lineage answers "what breaks if I drop this column", which Ptah could
// only answer after the drop. The edges come from view bodies the schema model
// already holds (stokaro/ptah#1712).

// schemaWith builds a database with one users table and the given views.
func schemaWith(views ...schemamodel.View) *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "User", Name: "users"}},
		Fields: []schemamodel.Field{
			{StructName: "User", Name: "id"},
			{StructName: "User", Name: "email"},
			{StructName: "User", Name: "created_at"},
		},
		Views: views,
	}
}

func TestDeriveResolvesAPlainColumnList(t *testing.T) {
	c := qt.New(t)
	db := schemaWith(schemamodel.View{Name: "active_users", Body: "SELECT id, email FROM users"})

	result := schemalineage.Derive(db)

	c.Assert(result.Undecided, qt.HasLen, 0)
	c.Assert(result.Edges, qt.DeepEquals, []schemalineage.Edge{
		{FromTable: "users", FromColumn: "email", ToView: "active_users", ToColumn: "email"},
		{FromTable: "users", FromColumn: "id", ToView: "active_users", ToColumn: "id"},
	})
}

// TestDeriveFollowsAnAliasToItsSource is the point of column-level lineage: the
// view column and the base column have different names, so a table-level edge
// could not answer which base column feeds which output.
func TestDeriveFollowsAnAliasToItsSource(t *testing.T) {
	c := qt.New(t)
	db := schemaWith(schemamodel.View{Name: "v", Body: "SELECT email AS contact FROM users"})

	result := schemalineage.Derive(db)

	c.Assert(result.Undecided, qt.HasLen, 0)
	c.Assert(result.Edges, qt.DeepEquals, []schemalineage.Edge{
		{FromTable: "users", FromColumn: "email", ToView: "v", ToColumn: "contact"},
	})
}

// TestDeriveExpandsAStarProjection covers the shape that names no columns.
//
// It resolves because the table declares them, which is why the schema model
// is the right place for this analysis rather than the SQL text alone.
func TestDeriveExpandsAStarProjection(t *testing.T) {
	c := qt.New(t)
	db := schemaWith(schemamodel.View{Name: "v", Body: "SELECT * FROM users"})

	result := schemalineage.Derive(db)

	c.Assert(result.Undecided, qt.HasLen, 0)
	c.Assert(result.Edges, qt.HasLen, 3)
	c.Assert(result.Edges[0], qt.Equals, schemalineage.Edge{
		FromTable: "users", FromColumn: "created_at", ToView: "v", ToColumn: "created_at",
	})
}

// TestDeriveAttributesEveryColumnAnExpressionNames keeps a computed column's
// dependencies. Dropping either input breaks the view, so both are edges.
func TestDeriveAttributesEveryColumnAnExpressionNames(t *testing.T) {
	c := qt.New(t)
	db := schemaWith(schemamodel.View{
		Name: "v",
		Body: "SELECT coalesce(email, id) AS who FROM users",
	})

	result := schemalineage.Derive(db)

	c.Assert(result.Undecided, qt.HasLen, 0)
	c.Assert(result.Edges, qt.DeepEquals, []schemalineage.Edge{
		{FromTable: "users", FromColumn: "email", ToView: "v", ToColumn: "who"},
		{FromTable: "users", FromColumn: "id", ToView: "v", ToColumn: "who"},
	})
}

func TestDeriveLeadingDecimalLiterals(t *testing.T) {
	c := qt.New(t)
	db := schemaWith(schemamodel.View{Name: "v", Body: "SELECT .5 AS constant, .5 * id AS half, id * .5 AS also_half FROM users"})

	result := schemalineage.Derive(db)

	c.Assert(result.Undecided, qt.HasLen, 0)
	c.Assert(result.Edges, qt.DeepEquals, []schemalineage.Edge{
		{FromTable: "users", FromColumn: "id", ToView: "v", ToColumn: "also_half"},
		{FromTable: "users", FromColumn: "id", ToView: "v", ToColumn: "half"},
	})
}

// TestDeriveResolvesAQualifiedColumnThroughAnAlias covers the table alias.
func TestDeriveResolvesAQualifiedColumnThroughAnAlias(t *testing.T) {
	c := qt.New(t)
	db := schemaWith(schemamodel.View{Name: "v", Body: "SELECT u.email AS mail FROM users u"})

	result := schemalineage.Derive(db)

	c.Assert(result.Undecided, qt.HasLen, 0)
	c.Assert(result.Edges, qt.DeepEquals, []schemalineage.Edge{
		{FromTable: "users", FromColumn: "email", ToView: "v", ToColumn: "mail"},
	})
}

// TestDeriveReportsAJoinAsUndecidedRatherThanGuessing is the reason Undecided
// exists.
//
// With two sources in scope an unqualified column cannot be attributed, and
// attributing it to the wrong table is worse than saying so: a caller asking
// "is it safe to drop this column" would be told yes about a column a view
// reads.
func TestDeriveReportsAJoinAsUndecidedRatherThanGuessing(t *testing.T) {
	c := qt.New(t)
	db := schemaWith(schemamodel.View{
		Name: "v",
		Body: "SELECT id FROM users JOIN orders ON orders.user_id = users.id",
	})

	result := schemalineage.Derive(db)

	c.Assert(result.Edges, qt.HasLen, 0)
	c.Assert(result.Undecided, qt.HasLen, 1)
	c.Assert(result.Undecided[0].View, qt.Equals, "v")
	c.Assert(result.Undecided[0].Reason, qt.Contains, "more than one source")
}

// TestDeriveReportsASubquerySourceAsUndecided covers the other unresolvable
// source shape.
func TestDeriveReportsASubquerySourceAsUndecided(t *testing.T) {
	c := qt.New(t)
	db := schemaWith(schemamodel.View{Name: "v", Body: "SELECT id FROM (SELECT id FROM users) s"})

	result := schemalineage.Derive(db)

	c.Assert(result.Edges, qt.HasLen, 0)
	c.Assert(result.Undecided, qt.HasLen, 1)
	c.Assert(result.Undecided[0].Reason, qt.Contains, "subquery")
}

// TestDeriveDoesNotMistakeASubqueryFromForTheSourcesOwn is why FROM detection
// tracks parenthesis depth. Without it the inner table would be read as the
// source and every edge would name the wrong table.
func TestDeriveDoesNotMistakeASubqueryFromForTheSourcesOwn(t *testing.T) {
	c := qt.New(t)
	db := schemaWith(schemamodel.View{
		Name: "v",
		Body: "SELECT (SELECT max(id) FROM audit) AS latest, email FROM users",
	})

	result := schemalineage.Derive(db)

	c.Assert(result.Undecided, qt.HasLen, 1)
	c.Assert(result.Undecided[0].Reason, qt.Contains, "subquery")
	c.Assert(result.Edges, qt.HasLen, 0)
}

// TestDeriveMarksMaterializedViews keeps the two kinds apart: refreshing a
// materialized view is a different operation from querying a view, so a
// consumer needs to know which it is looking at.
func TestDeriveMarksMaterializedViews(t *testing.T) {
	c := qt.New(t)
	db := schemaWith()
	db.MaterializedViews = []schemamodel.MaterializedView{
		{Name: "mv", Body: "SELECT id FROM users"},
	}

	result := schemalineage.Derive(db)

	c.Assert(result.Edges, qt.HasLen, 1)
	c.Assert(result.Edges[0].Materialized, qt.IsTrue)
}

// TestDeriveIsOrderedSoTwoRunsAgree keeps the output diffable. Go randomizes
// map iteration, and a lineage document that reorders itself between runs
// cannot be compared across schema versions.
func TestDeriveIsOrderedSoTwoRunsAgree(t *testing.T) {
	c := qt.New(t)
	db := schemaWith(
		schemamodel.View{Name: "zebra", Body: "SELECT id FROM users"},
		schemamodel.View{Name: "alpha", Body: "SELECT email, id FROM users"},
	)

	first := schemalineage.Derive(db)
	second := schemalineage.Derive(db)

	c.Assert(first, qt.DeepEquals, second)
	c.Assert(first.Edges[0].ToView, qt.Equals, "alpha")
	c.Assert(first.Edges[len(first.Edges)-1].ToView, qt.Equals, "zebra")
}

// TestDeriveOnAnEmptySchemaIsEmptyNotUndecided keeps "nothing to analyze" from
// reading as "could not analyze".
func TestDeriveOnAnEmptySchemaIsEmptyNotUndecided(t *testing.T) {
	c := qt.New(t)

	result := schemalineage.Derive(&schemamodel.Database{})

	c.Assert(result.Edges, qt.HasLen, 0)
	c.Assert(result.Undecided, qt.HasLen, 0)
}

// The three cases below were found by running the verb against real view
// shapes rather than by reading the parser. Each reported something false.

// TestDeriveDoesNotReportANumericLiteralAsAColumn covers both paths a literal
// can arrive on.
//
// The lexer does not separate numbers from identifiers, so `SELECT 1 AS one`
// and `WHEN id > 0` both reached the resolver as identifiers and were reported
// as source columns named "1" and "0" -- lineage naming columns that do not
// exist, which is worse than naming none. The two shapes take different code
// paths, and the first fix caught only one of them.
func TestDeriveDoesNotReportANumericLiteralAsAColumn(t *testing.T) {
	c := qt.New(t)
	db := schemaWith(
		schemamodel.View{Name: "bare", Body: "SELECT 1 AS one, email FROM users"},
		schemamodel.View{Name: "inexpr", Body: "SELECT CASE WHEN id > 0 THEN email ELSE email END AS pick FROM users"},
	)

	result := schemalineage.Derive(db)

	for _, edge := range result.Edges {
		c.Assert(isDigits(edge.FromColumn), qt.IsFalse,
			qt.Commentf("edge %+v names a numeric literal as a column", edge))
	}
	// The real columns beside the literals still resolve.
	c.Assert(result.Edges, qt.Contains, schemalineage.Edge{
		FromTable: "users", FromColumn: "email", ToView: "bare", ToColumn: "email",
	})
	c.Assert(result.Edges, qt.Contains, schemalineage.Edge{
		FromTable: "users", FromColumn: "email", ToView: "inexpr", ToColumn: "pick",
	})
}

// TestDeriveResolvesAnAliasWrittenWithoutAS covers `SELECT email contact`.
//
// It means exactly what `email AS contact` means, and was reported as
// unresolvable because the alias split required three tokens where this shape
// has two.
func TestDeriveResolvesAnAliasWrittenWithoutAS(t *testing.T) {
	c := qt.New(t)
	db := schemaWith(schemamodel.View{Name: "v", Body: "SELECT email contact FROM users"})

	result := schemalineage.Derive(db)

	c.Assert(result.Undecided, qt.HasLen, 0)
	c.Assert(result.Edges, qt.DeepEquals, []schemalineage.Edge{
		{FromTable: "users", FromColumn: "email", ToView: "v", ToColumn: "contact"},
	})
}

// isDigits reports whether every rune is a decimal digit.
func isDigits(value string) bool {
	if value == "" {
		return false
	}
	for _, r := range value {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

func TestProjectionAndClauses(t *testing.T) {
	for _, test := range []struct {
		dialect, query string
	}{
		{"postgres", "SELECT email FROM users WHERE id IN (1, 2)"},
		{"postgres", "SELECT email FROM users GROUP BY id, email"},
		{"postgres", "SELECT email FROM users ORDER BY email, id"},
		{"postgres", "SELECT email FROM users WHERE left(email, 1) = 'a'"},
		{"postgres", "SELECT DISTINCT ON (id) email FROM users"},
		{"sqlserver", "SELECT TOP 10 email FROM users"},
		{"sqlserver", "SELECT TOP (10) email FROM users"},
		{"sqlserver", "SELECT TOP (10) PERCENT WITH TIES email FROM users ORDER BY id"},
	} {
		t.Run(test.query, func(t *testing.T) {
			c := qt.New(t)
			db := schemaWith(schemamodel.View{Name: "v", Body: test.query})
			result := schemalineage.DeriveForDialect(db, test.dialect)
			c.Assert(result.Undecided, qt.HasLen, 0)
			c.Assert(result.Edges, qt.DeepEquals, []schemalineage.Edge{
				{FromTable: "users", FromColumn: "email", ToView: "v", ToColumn: "email"},
			})
		})
	}
}

func TestDistinctReadsAreNotOutputColumns(t *testing.T) {
	c := qt.New(t)
	db := schemaWith(schemamodel.View{Name: "v", Body: "SELECT DISTINCT ON (id) email FROM users"})
	c.Assert(schemalineage.Derive(db).Reads, qt.DeepEquals, []schemalineage.ViewRead{
		{Table: "users", Column: "id", ByView: "v"},
	})
}

func TestUnresolvedSources(t *testing.T) {
	for _, clause := range []string{"MINUS SELECT id FROM x", "OUTER APPLY f(id)", "CROSS APPLY f(id)", ", other"} {
		t.Run(clause, func(t *testing.T) {
			c := qt.New(t)
			db := schemaWith(schemamodel.View{Name: "v", Body: "SELECT email FROM users " + clause})
			result := schemalineage.Derive(db)
			c.Assert(result.Edges, qt.HasLen, 0)
			c.Assert(result.Undecided, qt.HasLen, 1)
		})
	}
}

// The relation of a view is known without an edge. A name with a parenthesis is
// the call of a function unless the schema declares the table, as before a table
// hint of SQL Server.
func TestDeriveNamesTheSourceOfAView(t *testing.T) {
	for _, test := range []struct {
		name, body, dialect string
		want                schemalineage.ViewSource
	}{
		{"no column", "SELECT count(*) AS c FROM users", "postgres", schemalineage.ViewSource{Relation: "users", ByView: "v"}},
		{"ONLY", "SELECT count(*) AS c FROM ONLY users u", "postgres", schemalineage.ViewSource{Relation: "users", ByView: "v"}},
		{"ONLY with parentheses", "SELECT count(*) AS c FROM ONLY (users) AS u WHERE u.id > 1", "postgres", schemalineage.ViewSource{Relation: "users", ByView: "v"}},
		{"ONLY with a schema in parentheses", "SELECT count(*) AS c FROM ONLY (app.users)", "postgres", schemalineage.ViewSource{Relation: "app.users", ByView: "v"}},
		{"a table named only with a hint", "SELECT count(*) AS c FROM only (NOLOCK)", "sqlserver", schemalineage.ViewSource{Relation: "only", ByView: "v", Function: true}},
		{"a table named only", "SELECT count(*) AS c FROM only AS o", "mysql", schemalineage.ViewSource{Relation: "only", ByView: "v"}},
		{"a function", "SELECT count(*) AS c FROM pick(1)", "postgres", schemalineage.ViewSource{Relation: "pick", ByView: "v", Function: true}},
		{"a hint", "SELECT count(*) AS c FROM users (NOLOCK)", "sqlserver", schemalineage.ViewSource{Relation: "users", ByView: "v"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			result := schemalineage.DeriveQualified(schemaWith(schemamodel.View{Name: "v", Body: test.body}), test.dialect)
			c.Assert(result.Undecided, qt.HasLen, 0)
			c.Assert(result.Sources, qt.DeepEquals, []schemalineage.ViewSource{test.want})
		})
	}
}

func TestSourcesKeepTheirSchema(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables:    []schemamodel.Table{{StructName: "A", Schema: "a", Name: "t"}, {StructName: "B", Schema: "b", Name: "t"}},
		Fields:    []schemamodel.Field{{StructName: "A", Name: "x"}, {StructName: "B", Name: "y"}},
		Views:     []schemamodel.View{{Name: "v", Body: "SELECT * FROM a.t"}, {Name: "w", Body: "SELECT * FROM b.t"}, {Name: "u", Body: "SELECT x FROM t"}},
		Functions: []schemamodel.Function{{Name: "r", Language: "plpgsql", Body: "BEGIN DELETE FROM a.t WHERE x = 1; END;"}},
	}
	result := schemalineage.DeriveForDialect(db, "postgres")
	c.Assert(result.Edges, qt.DeepEquals, []schemalineage.Edge{
		{FromTable: "a.t", FromColumn: "x", ToView: "v", ToColumn: "x"},
		{FromTable: "b.t", FromColumn: "y", ToView: "w", ToColumn: "y"},
	})
	c.Assert(result.Undecided, qt.HasLen, 1)
	c.Assert(result.Undecided[0].View, qt.Equals, "u")
	routines := deriveRoutines(c, db, "postgres")
	c.Assert(readTargets(routines), qt.DeepEquals, []string{"a.t.x:delete"})
	c.Assert(writeTargets(routines), qt.DeepEquals, []string{"a.t:delete"})
}

func TestDeriveQualifiedKeepsQuotedSourceNames(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{
			{Schema: "Sales", Name: "t", StructName: "Capital"},
			{Schema: "sales", Name: "t", StructName: "Lower"},
		},
		Fields: []schemamodel.Field{{StructName: "Capital", Name: "x"}, {StructName: "Lower", Name: "y"}},
		Views: []schemamodel.View{
			{Name: "v", Body: `SELECT * FROM "Sales".t`},
			{Name: "w", Body: "SELECT * FROM Sales.T"},
		},
	}
	result := schemalineage.DeriveQualified(db, "postgres")
	c.Assert(result.Undecided, qt.HasLen, 0)
	c.Assert(result.Edges, qt.DeepEquals, []schemalineage.Edge{
		{FromTable: "Sales.t", FromColumn: "x", ToView: "v", ToColumn: "x"},
		{FromTable: "sales.t", FromColumn: "y", ToView: "w", ToColumn: "y"},
	})
}

func TestProjectionSyntax(t *testing.T) {
	for _, tc := range []struct{ dialect, expr, col string }{
		{"postgres", `lower("Mixed")`, "Mixed"},
		{"sqlite", `u."Mixed"`, "Mixed"},
		{"postgres", `'x'::text = email`, "email"},
		{"postgres", `extract(year from created_at)`, "created_at"},
		{"postgres", `row_number() OVER (PARTITION BY id ORDER BY id DESC)`, "id"},
		{"sqlite", "CAST(id AS TEXT)", "id"},
		{"mysql", "CAST(id AS UNSIGNED)", "id"},
		{"mysql", `email = "Mixed"`, "email"},
	} {
		t.Run(tc.expr, func(t *testing.T) {
			c := qt.New(t)
			db := schemaWith(schemamodel.View{Name: "v", Body: "SELECT " + tc.expr + " AS m FROM users u"})
			db.Fields = append(db.Fields, schemamodel.Field{StructName: "User", Name: "Mixed"})
			result := schemalineage.DeriveForDialect(db, tc.dialect)
			c.Assert(result.Undecided, qt.HasLen, 0)
			c.Assert(result.Edges, qt.DeepEquals, []schemalineage.Edge{{FromTable: "users", FromColumn: tc.col, ToView: "v", ToColumn: "m"}})
		})
	}
}
func TestProjectionUnknownNames(t *testing.T) {
	for _, expr := range []string{"lower(missing)", "missing", "other.email"} {
		t.Run(expr, func(t *testing.T) {
			c := qt.New(t)
			db := schemaWith(schemamodel.View{Name: "v", Body: "SELECT " + expr + " AS m FROM users"})
			result := schemalineage.DeriveForDialect(db, "postgres")
			c.Assert(result.Undecided, qt.HasLen, 1)
			c.Assert(result.Edges, qt.HasLen, 0)
		})
	}
}
