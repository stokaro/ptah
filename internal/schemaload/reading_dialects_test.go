package schemaload_test

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/internal/rundiag"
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
	const unset = "no dialect is set"
	tests := []struct {
		name   string
		opts   schemaload.Options
		readAs string
	}{
		{"one file", schemaload.Options{SchemaFiles: single}, unset},
		{"two files", schemaload.Options{SchemaFiles: writeSchemaFiles(c, c.TempDir(), [][2]string{
			{"u.sql", "CREATE TABLE u (a String) ENGINE = MergeTree ORDER BY a;\n"}, {"t.sql", clickHouseColumns}})}, unset},
		{"a directory", schemaload.Options{SchemaFiles: []string{filepath.Dir(single[0])}}, unset},
		{"an assumed dialect", schemaload.Options{SchemaFiles: single, Dialect: "postgres", DialectAssumed: true},
			"it was read as postgres, the default"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			test.opts.Owners = builtintest.Runtime()

			_, err := schemaload.LoadContext(t.Context(), test.opts)

			c.Assert(err, qt.ErrorMatches, `error parsing schema file: .*unsupported column attribute: EPHEMERAL`+
				`; `+test.readAs+`, and the source reads with --dialect clickhouse`)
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

// The reads that look for a dialect are nobody's request, so what their readers
// say is not reported: PostgreSQL cuts the name of this table to 63 bytes, and
// its reader says so when it is the one asked.
func TestLoadReportsNothingOfTheDialectsItTries_FailurePath(t *testing.T) {
	c := qt.New(t)
	files := writeSchemaFiles(c, c.TempDir(), [][2]string{
		{"a.sql", "CREATE TABLE " + strings.Repeat("a", 70) + " (id INT);\n"},
		{"t.sql", "CREATE TABLE t (id INT, EXCLUDE USING gist (id WITH =));\n"},
	})
	report := rundiag.New(rundiag.Options{Stream: new(bytes.Buffer)})
	ctx := rundiag.With(t.Context(), report)

	_, err := schemaload.LoadContext(ctx, schemaload.Options{SchemaFiles: files, Owners: builtintest.Runtime()})
	tried := report.Drain()
	_, asked := schemaload.LoadContext(ctx, schemaload.Options{SchemaFiles: files, Owners: builtintest.Runtime(), Dialect: "postgres"})

	c.Assert(err, qt.ErrorMatches, `.*, and the source reads with --dialect postgres`)
	c.Assert(tried, qt.HasLen, 0)
	c.Assert(asked, qt.IsNil)
	c.Assert(report.Drain(), qt.HasLen, 1)
}
