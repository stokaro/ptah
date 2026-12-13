package schemafile_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/schemafile"
	"ptah.run/internal/schemaprep"
)

// primaryKeyNameSources are a document of each format that carries a primary
// key name, naming the key of items items_pk, by file name: SQL and DBML on
// the table, YAML in a constraint of the table and in a top-level one, and
// HCL in a primary_key label.
var primaryKeyNameSources = map[string]string{
	"schema.sql":  "CREATE TABLE items (id INT, CONSTRAINT items_pk PRIMARY KEY (id));\n",
	"schema.dbml": "Table items {\n  id int\n  Indexes {\n    id [pk, name: \"items_pk\"]\n  }\n}\n",
	"table.yaml": "tables:\n  items:\n    columns:\n      id:\n        type: INT\n        not_null: true\n" +
		"    constraints:\n      items_pk:\n        type: PRIMARY KEY\n        columns: [id]\n",
	"top.yaml": "tables:\n  items:\n    columns:\n      id:\n        type: INT\n        not_null: true\n" +
		"constraints:\n  items_pk:\n    type: PRIMARY KEY\n    table: items\n    columns: [id]\n",
	"schema.hcl": "schema \"main\" {}\ntable \"items\" {\n  schema = schema.main\n  column \"id\" {\n    null = false\n    type = int\n  }\n" +
		"  primary_key \"items_pk\" {\n    columns = [column.id]\n  }\n}\n",
}

// loadPrimaryKeyNameSource writes the source named file into a fresh directory
// and loads it for dialect.
func loadPrimaryKeyNameSource(c *qt.C, file, source, dialect string) (*schemamodel.Database, error) {
	c.Helper()
	path := filepath.Join(c.TempDir(), file)
	c.Assert(os.WriteFile(path, []byte(source), 0o600), qt.IsNil)
	runtime := builtintest.Runtime()
	return schemafile.LoadPath(c.Context(), path, schemafile.Options{
		Dialect: dialect, YAML: runtime.YAML(), SQL: runtime.SQL(), HCL: runtime.HCL(),
	})
}

// TestLoadPath_PrimaryKeyName_HappyPath pins the documents that load with a
// primary key name: on PostgreSQL, which gives the key the name, and on MySQL
// and MariaDB the name their server gives every key, PRIMARY, in any ASCII
// letter case.
func TestLoadPath_PrimaryKeyName_HappyPath(t *testing.T) {
	tests := []struct {
		name, file, source, dialect, want string
	}{
		{name: "SQL on PostgreSQL", file: "schema.sql", source: primaryKeyNameSources["schema.sql"], dialect: "postgres", want: "items_pk"},
		{name: "DBML on PostgreSQL", file: "schema.dbml", source: primaryKeyNameSources["schema.dbml"], dialect: "postgres", want: "items_pk"},
		{
			name: "the server's own name on MySQL", file: "schema.sql", dialect: "mysql", want: "PRIMARY",
			source: "CREATE TABLE items (id INT, CONSTRAINT PRIMARY PRIMARY KEY (id));\n",
		},
		{
			name: "the server's own name in DBML on MariaDB", file: "schema.dbml", dialect: "mariadb", want: "primary",
			source: "Table items {\n  id int\n  Indexes {\n    id [pk, name: \"primary\"]\n  }\n}\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			db, err := loadPrimaryKeyNameSource(c, test.file, test.source, test.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(db.Tables, qt.HasLen, 1)
			c.Assert(db.Tables[0].PrimaryKeyName, qt.Equals, test.want)
		})
	}
}

// TestLoadPath_PrimaryKeyName_FailurePath pins the refusal of a primary key
// name, in each format that carries one, on ClickHouse, whose grammar has no
// named primary key, and on MySQL and MariaDB, whose server names every key
// PRIMARY. Without the refusal each document loads, and the name is dropped
// where the key is created, without a word.
func TestLoadPath_PrimaryKeyName_FailurePath(t *testing.T) {
	const unnamed = `.*table "items" declares primary key "items_pk", and clickhouse keeps no name for a primary key, ` +
		`which is a clause of the table, so the key cannot carry the name; remove the name`
	const mysql = `.*table "items" declares primary key "items_pk", and mysql names every primary key PRIMARY, ` +
		`so the key cannot carry the name; remove the name`
	const mariadb = `.*table "items" declares primary key "items_pk", and mariadb names every primary key PRIMARY, ` +
		`so the key cannot carry the name; remove the name`
	tests := []struct {
		name, file, dialect, wantErr string
	}{
		{name: "SQL on ClickHouse", file: "schema.sql", dialect: "clickhouse", wantErr: unnamed},
		{name: "DBML on ClickHouse", file: "schema.dbml", dialect: "clickhouse", wantErr: unnamed},
		{name: "YAML table constraint on ClickHouse", file: "table.yaml", dialect: "clickhouse", wantErr: unnamed},
		{name: "SQL on MySQL", file: "schema.sql", dialect: "mysql", wantErr: mysql},
		{name: "DBML on MySQL", file: "schema.dbml", dialect: "mysql", wantErr: mysql},
		{name: "YAML table constraint on MySQL", file: "table.yaml", dialect: "mysql", wantErr: mysql},
		{name: "YAML top-level constraint on MySQL", file: "top.yaml", dialect: "mysql", wantErr: mysql},
		{name: "SQL on MariaDB", file: "schema.sql", dialect: "mariadb", wantErr: mariadb},
		{name: "DBML on MariaDB", file: "schema.dbml", dialect: "mariadb", wantErr: mariadb},
		{name: "YAML top-level constraint on MariaDB", file: "top.yaml", dialect: "mariadb", wantErr: mariadb},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			db, err := loadPrimaryKeyNameSource(c, test.file, primaryKeyNameSources[test.file], test.dialect)

			c.Assert(err, qt.ErrorIs, schemaprep.ErrPrimaryKeyNameLost)
			c.Assert(db, qt.IsNil)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

// TestLoadPath_PrimaryKeyNameInHCL_FailurePath pins the HCL row of the
// refusal: the reader refuses the primary_key label as it parses, at the
// block's position, by the same rule ([schemaprep.PrimaryKeyNameRefusal]),
// so the message names the label.
func TestLoadPath_PrimaryKeyNameInHCL_FailurePath(t *testing.T) {
	tests := []struct {
		dialect, wantErr string
	}{
		{dialect: "mysql", wantErr: `(?s).*schema.hcl:8,3-14: primary_key label "items_pk": mysql names every primary key PRIMARY, ` +
			`so the key cannot carry the name; remove the label`},
		{dialect: "mariadb", wantErr: `(?s).*schema.hcl:8,3-14: primary_key label "items_pk": mariadb names every primary key PRIMARY, ` +
			`so the key cannot carry the name; remove the label`},
	}
	for _, test := range tests {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)

			db, err := loadPrimaryKeyNameSource(c, "schema.hcl", primaryKeyNameSources["schema.hcl"], test.dialect)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(db, qt.IsNil)
		})
	}
}
