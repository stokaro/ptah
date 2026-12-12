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

// primaryKeyNameSources are a SQL and a DBML document that name the primary
// key of items items_pk, by file name.
var primaryKeyNameSources = map[string]string{
	"schema.sql":  "CREATE TABLE items (id INT, CONSTRAINT items_pk PRIMARY KEY (id));\n",
	"schema.dbml": "Table items {\n  id int\n  Indexes {\n    id [pk, name: \"items_pk\"]\n  }\n}\n",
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
// and MariaDB, whose grammar takes CONSTRAINT items_pk PRIMARY KEY and whose
// server names the key PRIMARY. A file is read in the engine's grammar, so it
// loads there as the statement runs; the HCL reader refuses the name.
func TestLoadPath_PrimaryKeyName_HappyPath(t *testing.T) {
	tests := []struct {
		name, file, source, dialect, want string
	}{
		{name: "SQL on PostgreSQL", file: "schema.sql", source: primaryKeyNameSources["schema.sql"], dialect: "postgres", want: "items_pk"},
		{name: "DBML on PostgreSQL", file: "schema.dbml", source: primaryKeyNameSources["schema.dbml"], dialect: "postgres", want: "items_pk"},
		{name: "SQL on MySQL", file: "schema.sql", source: primaryKeyNameSources["schema.sql"], dialect: "mysql", want: "items_pk"},
		{name: "DBML on MariaDB", file: "schema.dbml", source: primaryKeyNameSources["schema.dbml"], dialect: "mariadb", want: "items_pk"},
		{
			name: "the server's own name on MySQL", file: "schema.sql", dialect: "mysql", want: "PRIMARY",
			source: "CREATE TABLE items (id INT, CONSTRAINT PRIMARY PRIMARY KEY (id));\n",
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
// name on ClickHouse, whose grammar has no named primary key, in each format
// that carries one. Without the refusal each document loads, and the name is
// dropped where the key is created, without a word.
func TestLoadPath_PrimaryKeyName_FailurePath(t *testing.T) {
	const unnamed = `.*table "items" declares primary key "items_pk", and clickhouse keeps no name for a primary key, ` +
		`which is a clause of the table, so the key cannot carry the name; remove the name`
	tests := []struct {
		name, file, dialect, wantErr string
	}{
		{name: "SQL on ClickHouse", file: "schema.sql", dialect: "clickhouse", wantErr: unnamed},
		{name: "DBML on ClickHouse", file: "schema.dbml", dialect: "clickhouse", wantErr: unnamed},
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
