package lintkit_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/lintext"
	"ptah.run/internal/lintkit"
	"ptah.run/internal/lintscan"
)

// The table an ALTER TABLE alters is read past ONLY and IF EXISTS, as the
// author spelled it and normalized for comparison.
func TestAlterTableReference(t *testing.T) {
	for _, test := range []struct {
		sql  string
		want lintkit.TableReference
	}{
		{"ALTER TABLE users ADD COLUMN a int", lintkit.TableReference{Name: "users", Normalized: "USERS"}},
		{`ALTER TABLE IF EXISTS ONLY public."Users" ADD COLUMN a int`, lintkit.TableReference{Name: `public."Users"`, Normalized: "PUBLIC.USERS"}},
		{"DROP TABLE users", lintkit.TableReference{}},
	} {
		t.Run(test.sql, func(t *testing.T) {
			c := qt.New(t)
			statement := statements(test.sql)[0]
			c.Assert(lintkit.AlterTableReference(statement.Words, statement.SourceWords), qt.DeepEquals, test.want)
		})
	}
}

// A T-SQL bracketed name is one token, and its doubled closing bracket is
// one character of the name rather than a token boundary.
func TestAlterTableReference_SQLServer(t *testing.T) {
	for _, test := range []struct {
		sql  string
		want lintkit.TableReference
	}{
		{"ALTER TABLE [a]]b] ADD [c] int", lintkit.TableReference{Name: "[a]]b]", Normalized: "A]B"}},
		{"ALTER TABLE [dbo].[a]]b] ADD [c] int", lintkit.TableReference{Name: "[dbo].[a]]b]", Normalized: "DBO.A]B"}},
	} {
		t.Run(test.sql, func(t *testing.T) {
			c := qt.New(t)
			statements := lintscan.Split(test.sql, lintscan.ForDialect("sqlserver"))
			c.Assert(statements, qt.HasLen, 1)
			c.Assert(lintkit.AlterTableReference(statements[0].Words, statements[0].SourceWords), qt.DeepEquals, test.want)
		})
	}
}

// Every unique index a file builds is found, in file order: the spellings the
// package reads, and the sites a dialect's owner reported as effects.
func TestUniqueIndexSites(t *testing.T) {
	const sql = "CREATE UNIQUE INDEX CONCURRENTLY users_email ON users (email);\n" +
		"ALTER TABLE users ADD CONSTRAINT users_name UNIQUE (first, last), ADD COLUMN a int;\n" +
		"CREATE INDEX plain ON users (a);\n"
	c := qt.New(t)

	sites := lintkit.UniqueIndexSites(statements(sql))

	c.Assert(sites, qt.HasLen, 2)
	c.Assert([]any{sites[0].Statement, sites[0].Name, sites[0].Table.Normalized, sites[0].Columns, sites[0].Concurrently, sites[0].Label()},
		qt.DeepEquals, []any{0, "users_email", "USERS", []string{"email"}, true, "CREATE UNIQUE INDEX users_email"})
	c.Assert([]any{sites[1].Statement, sites[1].Name, sites[1].Table.Normalized, sites[1].Columns},
		qt.DeepEquals, []any{1, "users_name", "USERS", []string{"first", "last"}})
}

// A site an owner reported carries the owner's words, and its table is folded
// the way the package folds a reference it reads itself, so the two compare.
func TestUniqueIndexSites_Effects(t *testing.T) {
	c := qt.New(t)
	yql := lintscan.Split("ALTER TABLE `dir/Users` ADD INDEX by_email GLOBAL UNIQUE SYNC ON (email);", lintscan.ForDialect("ydb"))
	c.Assert(lintkit.UniqueIndexSites(yql), qt.HasLen, 0)
	yql[0].Effects = []lintext.Effect{{
		Fact: lintext.FactUniqueIndex, Object: "by_email", Table: "`dir/Users`", Columns: []string{"email"},
		Clause: "ADD INDEX", Failure: "YDB: Duplicate key found",
	}}

	sites := lintkit.UniqueIndexSites(yql)

	c.Assert(sites, qt.DeepEquals, []lintkit.UniqueIndexSite{{
		Statement: 0, Name: "by_email", Table: lintkit.TableReference{Name: "`dir/Users`", Normalized: "DIR/USERS"},
		Columns: []string{"email"}, Spelled: "ADD INDEX", Failure: "YDB: Duplicate key found",
	}})
	c.Assert(sites[0].Table.Normalized, qt.Equals, lintkit.AlterTableReference(yql[0].Words, yql[0].SourceWords).Normalized)
}

// A reference as written folds part by part; a dot inside quotes belongs to
// its part.
func TestNormalizeReference(t *testing.T) {
	for _, test := range []struct{ reference, want string }{
		{"users", "USERS"},
		{`public."Users"`, "PUBLIC.USERS"},
		{"`a.b`.c", "A.B.C"},
		{"`dir/users`", "DIR/USERS"},
	} {
		t.Run(test.reference, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(lintkit.NormalizeReference(test.reference), qt.Equals, test.want)
		})
	}
}

func TestNormalizeIdent(t *testing.T) {
	for _, test := range []struct{ word, want string }{{"users", "USERS"}, {`"Users"`, "USERS"}, {"`users`", "USERS"}} {
		t.Run(test.word, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(lintkit.NormalizeIdent(test.word), qt.Equals, test.want)
		})
	}
}

// A word is a string literal when the scanner kept a quoted string as it, an
// escape string included, and a string literal never names a column or table.
func TestStringLiteral(t *testing.T) {
	for _, test := range []struct {
		word          string
		literal, name bool
	}{
		{"'a'", true, false},
		{"''", true, false},
		{`E'it\'s'`, true, false},
		{"e'a'", true, false},
		{"E", false, true},
		{"E'", false, true},
		{"users", false, true},
		{`"users"`, false, true},
		{"[users]", false, true},
		{"[the total]", false, true},
		{"[DROP; TABLE]", false, true},
		{"[", false, false},
		{"[]", false, false},
		{"'", false, false},
	} {
		t.Run(test.word, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(lintkit.StringLiteral(test.word), qt.Equals, test.literal)
			c.Assert(lintkit.IdentLike(test.word), qt.Equals, test.name)
		})
	}
}

// SetNotNullColumns names the column of each ALTER [COLUMN] ... SET NOT NULL
// clause, as written and in clause order, and nothing for the spellings that
// set no column NOT NULL by that clause.
func TestSetNotNullColumns(t *testing.T) {
	for _, test := range []struct {
		sql  string
		want []string
	}{
		{"ALTER TABLE t ALTER COLUMN c SET NOT NULL", []string{"c"}},
		{`ALTER TABLE t ALTER COLUMN c SET NOT NULL, ALTER "Id" SET NOT NULL`, []string{"c", `"Id"`}},
		{"ALTER TABLE t ALTER COLUMN c DROP NOT NULL", nil},
		{"ALTER TABLE t ALTER COLUMN c SET DEFAULT 1", nil},
		{"ALTER TABLE t ADD CONSTRAINT c_nn CHECK (c IS NOT NULL)", nil},
	} {
		t.Run(test.sql, func(t *testing.T) {
			c := qt.New(t)
			statement := statements(test.sql)[0]
			c.Assert(lintkit.SetNotNullColumns(statement.Words, statement.SourceWords), qt.DeepEquals, test.want)
		})
	}
}

func TestAddedColumns_SQLiteAllowsNoType(t *testing.T) {
	for _, test := range []struct {
		name  string
		words []string
		index int
	}{
		{name: "explicit", words: []string{"ALTER", "TABLE", "T", "ADD", "COLUMN", "NOTE"}, index: 5},
		{name: "implicit", words: []string{"ALTER", "TABLE", "T", "ADD", "NOTE"}, index: 4},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			columns := lintkit.AddedColumns(test.words, false)
			c.Assert(columns, qt.DeepEquals, []lintkit.AddedColumn{{Name: test.index, End: len(test.words)}})
		})
	}
}
