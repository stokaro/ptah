package root_test

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
)

// readingDialectCommands are the native commands that read a SQL schema file
// under a dialect the operator did not choose: none, or a default of the
// command's own.
var readingDialectCommands = []struct {
	name   string
	args   []string
	readAs string
}{
	{"schema render", []string{"schema", "render"}, "no dialect is set"},
	{"schema export", []string{"schema", "export", "--to", "dbml"}, "no dialect is set"},
	{"schema lineage", []string{"schema", "lineage"}, "it was read as postgres, the default"},
	{"viz", []string{"viz"}, "it was read as postgres, the default"},
}

// TestACommandNamesTheDialectThatReadsItsSchemaFile gives each command a table
// as `ptah schema inspect --format sql` writes one of ClickHouse's. Only
// ClickHouse's grammar has the EPHEMERAL column, so the command refuses the
// file, and the refusal ends with the flag that reads it.
func TestACommandNamesTheDialectThatReadsItsSchemaFile(t *testing.T) {
	for _, test := range readingDialectCommands {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			schema := filepath.Join(t.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(schema, []byte("CREATE TABLE `t` (\n  `a` String,\n  `b` String EPHEMERAL,\n"+
				"  `c` String MATERIALIZED concat(`a`, `b`)\n) ENGINE = MergeTree ORDER BY `a`;\n"), 0o600), qt.IsNil)
			args := slices.Concat(test.args, []string{"--schema-file", schema})

			_, stderr, err := executeRootCommand(args...)
			_, readErrors, readErr := executeRootCommand(append(args, "--dialect", "clickhouse")...)

			c.Assert(err, qt.IsNotNil)
			c.Assert(stderr+err.Error(), qt.Contains,
				"unsupported column attribute: EPHEMERAL; "+test.readAs+", and the source reads with --dialect clickhouse")
			c.Assert(readErr, qt.IsNil, qt.Commentf("%s", readErrors))
		})
	}
}
