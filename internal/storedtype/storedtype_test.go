package storedtype_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/storedtype"
)

// TestOf_ReadsASynonymAsTheTypeTheServerStores reads each name a
// dialect's rules list as a synonym as the type the server stores for it,
// where a type's name stands: at the start, and after an opening parenthesis
// or a comma, but not as a ClickHouse tuple element's name.
func TestOf_ReadsASynonymAsTheTypeTheServerStores(t *testing.T) {
	tests := []struct {
		name, dialect, typ, want string
	}{
		{"MySQL BOOLEAN", "mysql", "BOOLEAN", "tinyint"},
		{"MySQL BOOL", "mysql", "BOOL", "tinyint"},
		{"MariaDB boolean", "mariadb", "boolean", "tinyint"},
		{"MySQL FIXED with its size", "mysql", "FIXED(8,1)", "decimal(8,1)"},
		{"SQL Server dec with its size", "sqlserver", "dec(8,1)", "decimal(8,1)"},
		{"ClickHouse DOUBLE PRECISION in a map", "clickhouse", "Map(String, DOUBLE PRECISION)", "Map(String, Float64)"},
		{"ClickHouse a tuple element named like a synonym", "clickhouse", "Tuple(year INT)", "Tuple(year Int32)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(storedtype.Of(test.dialect, test.typ), qt.Equals, test.want)
		})
	}
}

// TestOf_KeepsATypeNoSynonymNames keeps a type whose name no rule
// lists as it is written: the server stores it under that name.
func TestOf_KeepsATypeNoSynonymNames(t *testing.T) {
	tests := []struct {
		name, dialect, typ string
	}{
		{"MySQL TINYINT(1)", "mysql", "TINYINT(1)"},
		{"MySQL YEAR", "mysql", "YEAR"},
		{"SQL Server bit", "sqlserver", "bit"},
		{"PostgreSQL boolean", "postgres", "boolean"},
		{"ClickHouse a map of Float32", "clickhouse", "Map(String, Float32)"},
		{"a dialect nothing states rules for", "nosuchengine", "BOOLEAN"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(storedtype.Of(test.dialect, test.typ), qt.Equals, test.typ)
		})
	}
}
