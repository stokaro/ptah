package atlaslint_test

import (
	"strings"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/lintext"
	"ptah.run/internal/atlascodes"
	"ptah.run/internal/builtintest"
	migrationlint "ptah.run/migration/lint"
	"ptah.run/migration/migrationfile"
)

// The community binary prints the MF103 column type its dev database reports.
// Measured on v1.4.0, PostgreSQL 17 reports the catalog name of the type the
// migration wrote, so `int`, `int4` and `integer` all print `integer`, and
// SQLite reports the declared name, lower-cased and without its arguments.
func TestWriteMigrateLintText_SpellsTheMF103TypeAsTheEngineReportsIt_HappyPath(t *testing.T) {
	tests := []struct {
		dialect, written, want string
	}{
		{dialect: "postgres", written: "int", want: "integer"},
		{dialect: "postgres", written: "int4", want: "integer"},
		{dialect: "postgres", written: "INTEGER", want: "integer"},
		{dialect: "postgres", written: "int8", want: "bigint"},
		{dialect: "postgres", written: "int2", want: "smallint"},
		{dialect: "postgres", written: "varchar", want: "character varying"},
		{dialect: "postgres", written: "varchar(20)", want: "character varying(20)"},
		{dialect: "postgres", written: "character varying(255)", want: "character varying(255)"},
		{dialect: "postgres", written: "decimal(10, 2)", want: "numeric(10,2)"},
		{dialect: "postgres", written: "float8", want: "double precision"},
		{dialect: "postgres", written: "float4", want: "real"},
		{dialect: "postgres", written: "bool", want: "boolean"},
		{dialect: "postgres", written: "timestamp with time zone", want: "timestamptz"},
		{dialect: "postgres", written: "char(5)", want: "character(5)"},
		{dialect: "postgres", written: "int[]", want: "integer[]"},
		{dialect: "postgres", written: "serial", want: "serial"},
		{dialect: "sqlite", written: "INT", want: "int"},
		{dialect: "sqlite", written: "VARCHAR(255)", want: "varchar"},
		{dialect: "sqlite", written: "varchar(20)", want: "varchar"},
		{dialect: "sqlite", written: "decimal(10,2)", want: "decimal"},
		{dialect: "sqlite", written: "blob", want: "blob"},
	}
	for _, test := range tests {
		t.Run(test.dialect+" "+test.written, func(t *testing.T) {
			c := qt.New(t)
			text := compatLintText(c, compatLintAnalysis(c, test.dialect, "ALTER TABLE t ADD COLUMN d "+test.written+" NOT NULL;\n"))
			c.Assert(text, qt.Contains, `-- L1: Adding a non-nullable "`+test.want+`" column "d" will fail in case table`)
		})
	}
}

// A spelling the community binary was not measured on keeps Ptah's own prose
// rather than a type name it may never print.
func TestWriteMigrateLintText_SpellsTheMF103TypeAsTheEngineReportsIt_FailurePath(t *testing.T) {
	tests := []struct {
		dialect, written string
	}{
		{dialect: "postgres", written: "float(24)"},
		{dialect: "postgres", written: "bigserial"},
		{dialect: "postgres", written: "int[][]"},
		{dialect: "postgres", written: "integer(4)"},
		{dialect: "sqlite", written: "unsigned big int"},
		{dialect: "sqlite", written: "varchar(n)"},
	}
	for _, test := range tests {
		t.Run(test.dialect+" "+test.written, func(t *testing.T) {
			c := qt.New(t)
			text := compatLintText(c, compatLintAnalysis(c, test.dialect, "ALTER TABLE t ADD COLUMN d "+test.written+" NOT NULL;\n"))
			c.Assert(text, qt.Contains, "adding NOT NULL column d without a DEFAULT")
			c.Assert(text, qt.Not(qt.Contains), "Adding a non-nullable")
		})
	}
}

// rebuildLintText lints a SQLite table rebuild of t, whose id and c the dev
// database reports nullable, as `ptah-compat migrate lint` does.
func rebuildLintText(c *qt.C, sql string) string {
	c.Helper()
	analysis, err := migrationlint.AnalyzeFS(c.Context(), builtintest.Runtime(), fstest.MapFS{
		"1_change.sql": {Data: []byte(sql)},
	}, migrationlint.Options{
		Compatibility:  migrationlint.CompatibilityProfileAtlas,
		AtlasSelectors: atlascodes.SuppressedByOrName,
		DirFormat:      migrationfile.DirFormatAtlas,
		Dialect:        "sqlite",
		Baseline: []lintext.BaselineColumn{
			{Version: 1, Table: "t", Name: "id", DataType: "integer"},
			{Version: 1, Table: "t", Name: "c", DataType: "integer"},
		},
	})
	c.Assert(err, qt.IsNil)
	return compatLintText(c, analysis)
}

// The community binary folds a new_ table copy into one change of the table,
// so a copy that declares a nullable column NOT NULL without a DEFAULT is the
// nullable-to-NOT NULL change LT101 names. Measured on v1.4.0 with the same
// migration on sqlite://dev?mode=memory, line for line.
func TestWriteMigrateLintText_ReportsLT101ForARebuildThatSetsNotNull(t *testing.T) {
	c := qt.New(t)
	text := rebuildLintText(c, "CREATE TABLE new_t (id integer, c integer NOT NULL);\n"+
		"INSERT INTO new_t (id, c) SELECT id, c FROM t;\n"+
		"DROP TABLE t;\n"+
		"ALTER TABLE new_t RENAME TO t;\n")
	c.Assert(text, qt.Contains, "    -- data dependent changes detected:\n"+
		"      -- L1: Modifying nullable column \"c\" to non-nullable without default value might fail in\n"+
		"         case it contains NULL values https://atlasgo.io/lint/analyzers#LT101\n")
}

// The community binary prints nothing for the copy that gives the column a
// DEFAULT, and a copy under another name is a table drop, not a column change.
func TestWriteMigrateLintText_ReportsNoLT101ForAnotherRebuild(t *testing.T) {
	tests := []struct {
		name, sql string
	}{
		{
			name: "a DEFAULT on the NOT NULL column",
			sql: "CREATE TABLE new_t (id integer, c integer NOT NULL DEFAULT 0);\n" +
				"INSERT INTO new_t (id, c) SELECT id, IFNULL(c, 0) FROM t;\n" +
				"DROP TABLE t;\n" +
				"ALTER TABLE new_t RENAME TO t;\n",
		},
		{
			name: "a copy named tmp_t",
			sql: "CREATE TABLE tmp_t (id integer, c integer NOT NULL);\n" +
				"INSERT INTO tmp_t (id, c) SELECT id, c FROM t;\n" +
				"DROP TABLE t;\n" +
				"ALTER TABLE tmp_t RENAME TO t;\n",
		},
		{
			name: "NOT NULL only inside a CHECK",
			sql: "CREATE TABLE new_t (id integer, c integer CHECK (c IS NOT NULL));\n" +
				"INSERT INTO new_t (id, c) SELECT id, c FROM t;\n" +
				"DROP TABLE t;\n" +
				"ALTER TABLE new_t RENAME TO t;\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(rebuildLintText(c, test.sql), qt.Not(qt.Contains), "LT101")
		})
	}
}

func TestMySQLImplicitFill(t *testing.T) {
	for _, tc := range []struct{ definition, value string }{
		{"int", "0"}, {"varchar(20)", "''"}, {"enum('Ready','done')", "'Ready'"}, {"time", "'00:00:00'"}, {"timestamp", "'0000-00-00 00:00:00'"},
	} {
		t.Run(tc.definition, func(t *testing.T) {
			c := qt.New(t)
			text := compatLintText(c, compatLintAnalysis(c, "mysql", "ALTER TABLE t ADD COLUMN d "+tc.definition+" NOT NULL;"))
			c.Assert(text, qt.Contains, "#MY101")
			c.Assert(strings.Join(strings.Fields(text), " "), qt.Contains, tc.value)
			c.Assert(text, qt.Not(qt.Contains), "#MF103")
		})
	}
	for _, definition := range []string{"date", "datetime", "point"} {
		c := qt.New(t)
		text := compatLintText(c, compatLintAnalysis(c, "mysql", "ALTER TABLE t ADD COLUMN d "+definition+" NOT NULL;"))
		c.Assert(text, qt.Contains, "#MF103")
	}
	for _, definition := range []string{"text NOT NULL", "json NOT NULL", "int NOT NULL AUTO_INCREMENT UNIQUE", "int NOT NULL; UPDATE t SET d=1"} {
		c := qt.New(t)
		text := compatLintText(c, compatLintAnalysis(c, "mysql", "ALTER TABLE t ADD COLUMN d "+definition+";"))
		c.Assert(text, qt.Not(qt.Contains), "#MF103")
		c.Assert(text, qt.Not(qt.Contains), "#MY101")
	}
}

func TestMariaDBImplicitFill(t *testing.T) {
	for _, tc := range []struct{ definition, value string }{
		{"date", "'0000-00-00'"}, {"datetime", "'0000-00-00 00:00:00'"}, {"point", "an empty spatial value"},
		{"text", "''"}, {"blob", "''"}, {"json", "''"},
	} {
		t.Run(tc.definition, func(t *testing.T) {
			c := qt.New(t)
			text := compatLintText(c, compatLintAnalysis(c, "mariadb", "ALTER TABLE t ADD COLUMN d "+tc.definition+" NOT NULL;"))
			c.Assert(text, qt.Contains, "#MY101")
			c.Assert(strings.Join(strings.Fields(text), " "), qt.Contains, tc.value)
			c.Assert(text, qt.Not(qt.Contains), "#MF103")
		})
	}
}
