package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
)

// SQLite holds a quoted default on a BOOLEAN column as the string written, and
// DEFAULT "false" is the string 'false' there. Read as the number 0 on one side
// alone, a database that already holds the declared default was rebuilt on every
// apply (stokaro/ptah#7733).
func TestCompareSQLiteStringDefault_Held(t *testing.T) {
	tests := []struct{ name, column, reported string }{
		{"double-quoted false", `a BOOLEAN DEFAULT "false"`, "'false'"},
		{"double-quoted true", `a BOOLEAN DEFAULT "true"`, "'true'"},
		{"single-quoted false", "a BOOLEAN DEFAULT 'false'", "'false'"},
		{"an integer column", `a INTEGER DEFAULT "true"`, "'true'"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			modified := compareDeclaredDefault(c, platform.SQLite, test.column, test.reported)

			c.Assert(modified, qt.Equals, 0)
		})
	}
}

// The control: another string, and the two quote characters a damaged database
// holds, are still changes.
func TestCompareSQLiteStringDefault_Changed(t *testing.T) {
	tests := []struct{ name, column, reported string }{
		{"the other boolean", `a BOOLEAN DEFAULT "false"`, "'true'"},
		{"the quotes are part of the string", `a BOOLEAN DEFAULT "false"`, `'"false"'`},
		{"an empty string held as two quotes", `a TEXT DEFAULT ""`, `'""'`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			modified := compareDeclaredDefault(c, platform.SQLite, test.column, test.reported)

			c.Assert(modified, qt.Equals, 1)
		})
	}
}

func TestCompareSQLiteBooleanDefaultsUseColumnAffinity(t *testing.T) {
	tests := []struct {
		name, column, reported string
		modified               int
	}{
		{"true from the catalog", "a INTEGER DEFAULT 1", "TRUE", 0},
		{"false from the catalog", "a REAL DEFAULT 0", "false", 0},
		{"a true declaration", "a INTEGER DEFAULT TRUE", "1", 0},
		{"a false declaration", "a NUMERIC DEFAULT FALSE", "0", 0},
		{"a different boolean", "a INTEGER DEFAULT 0", "TRUE", 1},
		{"a string on INTEGER", "a INTEGER DEFAULT 1", "'true'", 1},
		{"a string on TEXT", "a TEXT DEFAULT '1'", "TRUE", 1},
		{"a string on BLOB", "a BLOB DEFAULT '0'", "FALSE", 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(compareDeclaredDefault(c, platform.SQLite, test.column, test.reported), qt.Equals, test.modified)
		})
	}
}
