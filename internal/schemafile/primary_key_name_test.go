package schemafile_test

import (
	"fmt"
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

// TestLoadPath_PrimaryKeyName_HappyPath pins the documents that keep a primary
// key name: on PostgreSQL, which gives the key the name, and on MySQL with the
// name the server gives every key.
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
// name the engine cannot give the key, in each format that carries one:
// ClickHouse keeps no name for a primary key, and MySQL and MariaDB name every
// key PRIMARY. Without the refusal each document loads, and the name is
// dropped where the key is created, without a word.
func TestLoadPath_PrimaryKeyName_FailurePath(t *testing.T) {
	const (
		unnamed = `.*table "items" declares primary key "items_pk", and clickhouse keeps no name for a primary key, ` +
			`which is a clause of the table, so the key cannot carry the name; remove the name`
		renamed = `.*table "items" declares primary key "items_pk", and %s names every primary key PRIMARY, ` +
			`so the key cannot carry the name; remove the name`
	)
	tests := []struct {
		name, file, dialect, wantErr string
	}{
		{name: "SQL on ClickHouse", file: "schema.sql", dialect: "clickhouse", wantErr: unnamed},
		{name: "DBML on ClickHouse", file: "schema.dbml", dialect: "clickhouse", wantErr: unnamed},
		{name: "SQL on MySQL", file: "schema.sql", dialect: "mysql", wantErr: fmt.Sprintf(renamed, "mysql")},
		{name: "DBML on MariaDB", file: "schema.dbml", dialect: "mariadb", wantErr: fmt.Sprintf(renamed, "mariadb")},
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
