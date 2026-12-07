package schemafile_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/schemafile"
)

// The declaration ledger of a schema directory compares two names the way the
// server of the directory's dialect compares them, which is how the read of a
// single file compares them. Measured on each server with the two statements in
// one session:
//
//   - ClickHouse 26.11.9 keeps `W` and `w` apart: CREATE VIEW W and CREATE
//     VIEW w both run, and system.tables lists both. So do CREATE TABLE T and
//     CREATE TABLE t. CREATE TABLE t a second time answers Code 57,
//     TABLE_ALREADY_EXISTS.
//   - PostgreSQL 18.7 keeps `"T"` and `t` apart, and pg_class lists both. An
//     unquoted T is folded to t and answers `relation "t" already exists`.
//   - SQLite 3.54 folds ASCII letters: a table T after a table t answers
//     "table T already exists".
//   - MySQL 26.10 under lower_case_table_names 0 keeps a table T and a table t
//     apart, and compares index and trigger names without case: an index IDX
//     beside an index idx on one table answers Error 1061, and a trigger G
//     beside a trigger g Error 1359. PostgreSQL 18.7 creates an index "IDX"
//     beside an index idx.

// TestLoadPathSchemaDirNameCase_HappyPath loads directories whose names differ
// only in case on a server that keeps them apart, and states every object the
// load declares. Keyed in lower case, the ledger refuses the second name of
// each pair.
func TestLoadPathSchemaDirNameCase_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		files   map[string]string
		want    []string
	}{
		{
			name:    "ClickHouse views in one file",
			dialect: "clickhouse",
			files: map[string]string{
				"1_a.sql": "CREATE VIEW W AS SELECT 3 AS z;\nCREATE VIEW w AS SELECT 4 AS q;\n",
			},
			want: []string{"view W", "view w"},
		},
		{
			name:    "ClickHouse views in two files",
			dialect: "clickhouse",
			files: map[string]string{
				"1_a.sql": "CREATE VIEW W AS SELECT 3 AS z;\n",
				"2_b.sql": "CREATE VIEW w AS SELECT 4 AS q;\n",
			},
			want: []string{"view W", "view w"},
		},
		{
			name:    "ClickHouse tables in two files",
			dialect: "clickhouse",
			files: map[string]string{
				"1_a.sql": "CREATE TABLE T (a Int32) ENGINE = MergeTree ORDER BY a;\n",
				"2_b.sql": "CREATE TABLE t (a Int32) ENGINE = MergeTree ORDER BY a;\n",
			},
			want: []string{"table T", "table t"},
		},
		{
			name:    "PostgreSQL quoted and unquoted tables in two files",
			dialect: "postgres",
			files: map[string]string{
				"1_a.sql": "CREATE TABLE \"T\" (a integer);\n",
				"2_b.sql": "CREATE TABLE t (a integer);\n",
			},
			want: []string{"table T", "table t"},
		},
		{
			name:    "PostgreSQL quoted and unquoted indexes in two files",
			dialect: "postgres",
			files: map[string]string{
				"1_a.sql": "CREATE TABLE t (a integer);\nCREATE INDEX idx ON t (a);\n",
				"2_b.sql": "CREATE INDEX \"IDX\" ON t (a);\n",
			},
			want: []string{"index IDX", "index idx", "table t"},
		},
		{
			name:    "MySQL tables in two files",
			dialect: "mysql",
			files: map[string]string{
				"1_a.sql": "CREATE TABLE T (a int);\n",
				"2_b.sql": "CREATE TABLE t (a int);\n",
			},
			want: []string{"table T", "table t"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := writeSchemaDir(c, test.files)

			db, err := schemafile.LoadPath(t.Context(), dir, schemafile.Options{
				YAML: builtintest.Runtime().YAML(), SQL: builtintest.Runtime().SQL(), HCL: builtintest.Runtime().HCL(), Dialect: test.dialect,
			})

			c.Assert(err, qt.IsNil)
			c.Assert(declaredObjectNames(db), qt.DeepEquals, test.want)
		})
	}
}

// TestLoadPathSchemaDirNameCase_FailurePath is the control set: a directory
// that declares one name twice, as its server compares names, is still
// refused. The last row holds the guard of a later file to the same
// comparison, so `CREATE OR REPLACE VIEW w` does not admit a second `CREATE
// VIEW W` on a server that keeps the two apart.
func TestLoadPathSchemaDirNameCase_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		files   map[string]string
		wantErr string
	}{
		{
			name:    "SQLite folds ASCII letters",
			dialect: "sqlite",
			files: map[string]string{
				"1_a.sql": "CREATE TABLE T (a INTEGER);\n",
				"2_b.sql": "CREATE TABLE t (a INTEGER);\n",
			},
			wantErr: `read state from "2_b.sql": table "t" already exists`,
		},
		{
			name:    "PostgreSQL folds an unquoted name",
			dialect: "postgres",
			files: map[string]string{
				"1_a.sql": "CREATE TABLE T (a integer);\n",
				"2_b.sql": "CREATE TABLE t (a integer);\n",
			},
			wantErr: `read state from "2_b.sql": table "t" already exists`,
		},
		{
			name:    "ClickHouse refuses one name twice",
			dialect: "clickhouse",
			files: map[string]string{
				"1_a.sql": "CREATE VIEW W AS SELECT 3 AS z;\n",
				"2_b.sql": "CREATE VIEW W AS SELECT 4 AS q;\n",
			},
			wantErr: `read state from "2_b.sql": view "W" already exists`,
		},
		{
			name:    "ClickHouse guards only the name the guard writes",
			dialect: "clickhouse",
			files: map[string]string{
				"1_a.sql": "CREATE VIEW W AS SELECT 3 AS z;\n",
				"2_b.sql": "CREATE VIEW W AS SELECT 4 AS q;\nCREATE OR REPLACE VIEW w AS SELECT 5 AS r;\n",
			},
			wantErr: `read state from "2_b.sql": view "W" already exists`,
		},
		{
			name:    "MySQL compares index names without case",
			dialect: "mysql",
			files: map[string]string{
				"1_a.sql": "CREATE TABLE t (a int, b int);\nCREATE INDEX idx ON t (a);\n",
				"2_b.sql": "CREATE INDEX IDX ON t (b);\n",
			},
			wantErr: `read state from "2_b.sql": index "t.IDX" already exists`,
		},
		{
			name:    "MySQL compares index names without case in one file",
			dialect: "mysql",
			files: map[string]string{
				"1_a.sql": "CREATE TABLE t (a int, b int);\nCREATE INDEX idx ON t (a);\nCREATE INDEX IDX ON t (b);\n",
			},
			wantErr: `read state from "1_a.sql": index "t.IDX" already exists`,
		},
		{
			name:    "MySQL compares trigger names without case",
			dialect: "mysql",
			files: map[string]string{
				"1_a.sql": "CREATE TABLE t (a int);\nCREATE TRIGGER g BEFORE INSERT ON t FOR EACH ROW SET NEW.a = 1;\n",
				"2_b.sql": "CREATE TRIGGER G BEFORE UPDATE ON t FOR EACH ROW SET NEW.a = 2;\n",
			},
			wantErr: `read state from "2_b.sql": trigger "t.G" already exists`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := writeSchemaDir(c, test.files)

			db, err := schemafile.LoadPath(t.Context(), dir, schemafile.Options{
				YAML: builtintest.Runtime().YAML(), SQL: builtintest.Runtime().SQL(), HCL: builtintest.Runtime().HCL(), Dialect: test.dialect,
			})

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(db, qt.IsNil)
		})
	}
}

// declaredObjectNames is each table, view and index db declares, as
// `<kind> <name>`, in byte order.
func declaredObjectNames(db *schemamodel.Database) []string {
	declared := make([]string, 0, len(db.Tables)+len(db.Views)+len(db.Indexes))
	for _, table := range db.Tables {
		declared = append(declared, "table "+table.Name)
	}
	for _, view := range db.Views {
		declared = append(declared, "view "+view.Name)
	}
	for _, index := range db.Indexes {
		declared = append(declared, "index "+index.Name)
	}
	slices.Sort(declared)
	return declared
}
