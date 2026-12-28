package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
)

// TestRead_KeepsTheTypeTextOfAColumn pins that a column keeps the type the file
// states, letter case included, and that a file with the types "Mood" and mood
// reads Mood as the second one, which is what the server does.
func TestRead_KeepsTheTypeTextOfAColumn(t *testing.T) {
	const moods = "CREATE TYPE \"Mood\" AS ENUM ('a');\nCREATE TYPE mood AS ENUM ('a');\n"
	tests := []struct {
		name, dialect, types, column string
		want                         string
	}{
		{name: "a built-in type", dialect: platform.Postgres, column: "VARCHAR(20)", want: "VARCHAR(20)"},
		{name: "a type of CockroachDB", dialect: platform.CockroachDB, column: "STRING(20)", want: "STRING(20)"},
		{name: "a type of CockroachDB in mixed letters", dialect: platform.CockroachDB, column: "Bytes", want: "Bytes"},
		{name: "an extension's type", dialect: platform.Postgres, column: "CITEXT", want: "CITEXT"},
		{name: "a declared enum in capitals", dialect: platform.Postgres, types: moods, column: "MOOD", want: "MOOD"},
		{name: "the text of a quoted name without its quotes", dialect: platform.Postgres, types: moods, column: "Mood", want: "mood"},
		{name: "a quoted name", dialect: platform.Postgres, types: moods, column: `"Mood"`, want: `"Mood"`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, err := readFolded(c, test.dialect, test.types+"CREATE TABLE t (c "+test.column+");", catalog.NameFoldingUnknown)

			c.Assert(err, qt.IsNil)
			c.Assert(database.Fields, qt.HasLen, 1)
			c.Assert(database.Fields[0].Type, qt.Equals, test.want)
		})
	}
}

func TestReadWith_DuplicateEnum_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name, first, second string
	}{
		{"same values", "CREATE TYPE mood AS ENUM ('one');", "CREATE TYPE mood AS ENUM ('one');"},
		{"different values", "CREATE TYPE mood AS ENUM ('one');", "CREATE TYPE MOOD AS ENUM ('two');"},
		{"default schema", "CREATE TYPE public.mood AS ENUM ('one');", "CREATE TYPE mood AS ENUM ('two');"},
		{"table row type", "CREATE TABLE mood (id int);", "CREATE TYPE mood AS ENUM ('two');"},
		{"table after enum", "CREATE TYPE mood AS ENUM ('one');", "CREATE TABLE mood (id int);"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := readWithBuiltinOwners(c, test.first+"\n"+test.second, "postgres")
			c.Assert(err, qt.ErrorMatches, `line 2, column 1: type "mood" already exists`)
		})
	}
}
