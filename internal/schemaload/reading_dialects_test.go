package schemaload_test

import (
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/internal/schemaload"
)

const (
	clickHouseColumns = "CREATE TABLE t (a String, b String EPHEMERAL, c String MATERIALIZED concat(a, b)) ENGINE = MergeTree ORDER BY a;\n"
	mysqlTable        = "CREATE TABLE m (id INT PRIMARY KEY, KEY k (id) USING BTREE COMMENT 'x');\n"
)

// A SQL source the shared grammar refuses is refused with the dialects that
// read it, whichever way the load reaches it, and under a dialect the command
// assumed as under none.
func TestLoadNamesTheDialectThatReadsTheSource_FailurePath(t *testing.T) {
	c := qt.New(t)
	single := writeSchemaFiles(c, c.TempDir(), [][2]string{{"t.sql", clickHouseColumns}})
	tests := []struct {
		name string
		opts schemaload.Options
	}{
		{"one file", schemaload.Options{SchemaFiles: single}},
		{"two files", schemaload.Options{SchemaFiles: writeSchemaFiles(c, c.TempDir(), [][2]string{
			{"u.sql", "CREATE TABLE u (a String) ENGINE = MergeTree ORDER BY a;\n"}, {"t.sql", clickHouseColumns}})}},
		{"a directory", schemaload.Options{SchemaFiles: []string{filepath.Dir(single[0])}}},
		{"an assumed dialect", schemaload.Options{SchemaFiles: single, Dialect: "postgres", DialectAssumed: true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			test.opts.Owners = builtintest.Runtime()

			_, err := schemaload.LoadContext(t.Context(), test.opts)

			c.Assert(err, qt.ErrorMatches, `error parsing schema file: .*unsupported column attribute: EPHEMERAL`+
				`; no dialect is set, and the source reads with --dialect clickhouse`)
		})
	}
}

// A refusal no dialect lifts, and one under a dialect the operator chose,
// carries no advice.
func TestLoadNamesNoDialect_FailurePath(t *testing.T) {
	c := qt.New(t)
	tests := []struct {
		name    string
		opts    schemaload.Options
		wantErr string
	}{
		{"a typing mistake", schemaload.Options{SchemaFiles: writeSchemaFiles(c, c.TempDir(), [][2]string{{"t.sql", "CREATE TABEL t (id INT);\n"}})}, `.*unsupported CREATE target: TABEL`},
		{"a chosen dialect", schemaload.Options{SchemaFiles: writeSchemaFiles(c, c.TempDir(), [][2]string{{"t.sql", clickHouseColumns}}), Dialect: "postgres"}, `.*unsupported column attribute: EPHEMERAL`},
		{"files of two engines", schemaload.Options{SchemaFiles: writeSchemaFiles(c, c.TempDir(), [][2]string{{"t.sql", clickHouseColumns}, {"m.sql", mysqlTable}})}, `.*unsupported column attribute: EPHEMERAL`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			test.opts.Owners = builtintest.Runtime()

			_, err := schemaload.LoadContext(t.Context(), test.opts)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}
