package schemafile_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/schemafile"
)

// The declaration ledger of a schema directory compares two trigger names
// where the server of the directory's dialect keeps them. Measured with the
// statements of each directory in one session: sqlite3 3.54.0 and MySQL 26.10
// refuse a trigger H on u after a trigger h on t, PostgreSQL 18.7 creates both,
// and MariaDB 12.3 under lower_case_table_names 0 creates a trigger G beside a
// trigger g on one table. Keyed by its table, a trigger of a second file
// passed the ledger on SQLite and MySQL; keyed as an index name, MariaDB's
// second trigger was refused.

// TestLoadPathSchemaDirTriggerNames_HappyPath loads directories whose triggers
// the server creates, and states each trigger the load declares as
// `<table>.<name>`.
func TestLoadPathSchemaDirTriggerNames_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		files   map[string]string
		want    []string
	}{
		{
			name:    "PostgreSQL keeps one name on two tables",
			dialect: "postgres",
			files: map[string]string{
				"1_a.sql": "CREATE TABLE t (a int);\nCREATE TABLE u (a int);\n" +
					"CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RETURN NEW; END$$;\n" +
					"CREATE TRIGGER h BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION f();\n",
				"2_b.sql": "CREATE TRIGGER h BEFORE INSERT ON u FOR EACH ROW EXECUTE FUNCTION f();\n",
			},
			want: []string{"t.h", "u.h"},
		},
		{
			name:    "MariaDB keeps two names that differ in case",
			dialect: "mariadb",
			files: map[string]string{
				"1_a.sql": "CREATE TABLE t (a int);\nCREATE TRIGGER g BEFORE INSERT ON t FOR EACH ROW SET NEW.a = 1;\n",
				"2_b.sql": "CREATE TRIGGER G BEFORE UPDATE ON t FOR EACH ROW SET NEW.a = 2;\n",
			},
			want: []string{"t.G", "t.g"},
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
			c.Assert(declaredTriggerNames(db), qt.DeepEquals, test.want)
		})
	}
}

// TestLoadPathSchemaDirTriggerNames_FailurePath loads directories whose second
// file declares a trigger under a name the server's trigger namespace holds.
func TestLoadPathSchemaDirTriggerNames_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		files   map[string]string
		wantErr string
	}{
		{
			name:    "SQLite keeps one namespace per schema",
			dialect: "sqlite",
			files: map[string]string{
				"1_a.sql": "CREATE TABLE t (a INTEGER);\nCREATE TABLE u (a INTEGER);\n" +
					"CREATE TRIGGER h AFTER INSERT ON t BEGIN SELECT 1; END;\n",
				"2_b.sql": "CREATE TRIGGER H AFTER INSERT ON u BEGIN SELECT 1; END;\n",
			},
			wantErr: `read state from "2_b.sql": trigger "u.H" already exists`,
		},
		{
			name:    "MySQL keeps one namespace per schema",
			dialect: "mysql",
			files: map[string]string{
				"1_a.sql": "CREATE TABLE t (a int);\nCREATE TABLE u (a int);\n" +
					"CREATE TRIGGER h BEFORE INSERT ON t FOR EACH ROW SET NEW.a = 1;\n",
				"2_b.sql": "CREATE TRIGGER H BEFORE INSERT ON u FOR EACH ROW SET NEW.a = 1;\n",
			},
			wantErr: `read state from "2_b.sql": trigger "u.H" already exists`,
		},
		{
			name:    "PostgreSQL keeps one namespace per table",
			dialect: "postgres",
			files: map[string]string{
				"1_a.sql": "CREATE TABLE t (a int);\n" +
					"CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RETURN NEW; END$$;\n" +
					"CREATE TRIGGER h BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION f();\n",
				"2_b.sql": "CREATE TRIGGER h BEFORE UPDATE ON t FOR EACH ROW EXECUTE FUNCTION f();\n",
			},
			wantErr: `read state from "2_b.sql": trigger "t.h" already exists`,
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

// declaredTriggerNames is each trigger db declares, as `<table>.<name>`, in
// byte order.
func declaredTriggerNames(db *schemamodel.Database) []string {
	declared := make([]string, 0, len(db.Triggers))
	for _, trigger := range db.Triggers {
		declared = append(declared, trigger.Table+"."+trigger.Name)
	}
	slices.Sort(declared)
	return declared
}
