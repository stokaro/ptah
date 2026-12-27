package pgtypename_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/pgtypename"
)

var declared = pgtypename.Declared{
	{Name: "mood"}, {Name: "Mood"}, {Name: "order"}, {Schema: "app", Name: "status"}, {Schema: "app", Name: "Role"},
	{Schema: "app", Name: "float"}, {Schema: "app", Name: "money"}, {Schema: "a", Name: "st"}, {Schema: "b", Name: "st"}, {Name: "own"}, {Schema: "b", Name: "own"},
}

// TestDeclared_Spelled pins the text each spelling is written as.
func TestDeclared_Spelled(t *testing.T) {
	tests := []struct {
		label, spelling string
		sqlText         bool
		want            string
	}{
		{label: "a plain name", spelling: "mood", want: "mood"},
		{label: "a name written as declared", spelling: "Mood", want: `"Mood"`},
		{label: "the same text in SQL names another type", spelling: "Mood", sqlText: true, want: "Mood"},
		{label: "a quoted name", spelling: `"Mood"`, sqlText: true, want: `"Mood"`},
		{label: "a reserved word", spelling: "order", want: `"order"`},
		{label: "a schema of the declaration", spelling: "status", want: "app.status"},
		{label: "a schema and a letter case", spelling: "Role[]", want: `app."Role"[]`},
		{label: "a quoted name takes the schema", spelling: `"Role"`, sqlText: true, want: `app."Role"`},
		{label: "array bounds stay", spelling: "status[3][]", want: "app.status[3][]"},
		{label: "an author's schema stays as written", spelling: `"app"."status"`, want: `"app"."status"`},
		{label: "two schemas and none of them is meant", spelling: "st", want: "st"},
		{label: "the schema the connection resolves to", spelling: "own", want: "own"},
		{label: "another type", spelling: "integer", want: "integer"},
		{label: "a word of the grammar", spelling: "float", want: "float"},
		{label: "a name of pg_catalog in another letter case", spelling: "MONEY[]", want: "MONEY[]"},
		{label: "a declared type of such a name", spelling: "app.float", want: "app.float"},
		{label: "a built-in type of several words", spelling: "character varying(10)", want: "character varying(10)"},
	}
	for _, test := range tests {
		t.Run(test.label, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(declared.Spelled(pgtypename.Spelling{Text: test.spelling, SQL: test.sqlText}), qt.Equals, test.want)
		})
	}
}

// TestDeclared_Find pins which declaration each spelling names.
func TestDeclared_Find(t *testing.T) {
	tests := []struct {
		label, spelling string
		want            pgtypename.Declaration
		found           bool
	}{
		{label: "a name", spelling: "status", want: pgtypename.Declaration{Schema: "app", Name: "status"}, found: true},
		{label: "a folded name", spelling: "STATUS", want: pgtypename.Declaration{Schema: "app", Name: "status"}, found: true},
		{label: "an array of a type of another schema", spelling: `b.st[]`, want: pgtypename.Declaration{Schema: "b", Name: "st"}, found: true},
		{label: "a schema a declaration does not name", spelling: "public.mood", want: pgtypename.Declaration{Name: "mood"}, found: true},
		{label: "a schema one of two declarations names", spelling: "b.own", want: pgtypename.Declaration{Schema: "b", Name: "own"}, found: true},
		{label: "another schema", spelling: "c.st"},
		{label: "two schemas", spelling: "st"},
		{label: "a letter case no declaration has", spelling: `"MOOD"`},
	}
	for _, test := range tests {
		t.Run(test.label, func(t *testing.T) {
			c := qt.New(t)

			found, ok := declared.Find(pgtypename.Spelling{Text: test.spelling})

			c.Assert(ok, qt.Equals, test.found)
			c.Assert(found, qt.Equals, test.want)
		})
	}
}
