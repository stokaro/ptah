package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// serverDatabases are the user databases of a whole server, as its reader
// describes them.
func serverDatabases() *catalog.Database {
	return &catalog.Database{Schemas: []catalog.Schema{
		{Name: "r1", Charset: "utf8mb4", Collate: "utf8mb4_0900_ai_ci"},
		{Name: "r3", Charset: "utf8mb4", Collate: "utf8mb4_0900_ai_ci"},
	}}
}

// declaredDatabases is a declaration of r1, with the attributes given, and of
// r9 with a collation of its own.
func declaredDatabases(r1 schemamodel.Schema) *schemamodel.Database {
	r1.Name = "r1"
	return &schemamodel.Database{Schemas: []schemamodel.Schema{
		r1,
		{Name: "r9", Charset: "utf8mb4", Collate: "utf8mb4_bin"},
		{Name: "mysql"},
	}}
}

// TestCompareWithDatabaseInfo_ComparesTheDatabasesOfAWholeServer_HappyPath
// compares the databases of a connection to a whole MySQL-family server, as
// the pinned community binary v1.3.0 does (stokaro/ptah#3789): measured on
// MySQL 8.4.11 and MariaDB 11.8.9, a database only the file declares is
// created, one only the server holds is dropped, and a declared character set
// or collation that differs is changed. A database the server owns is never
// planned, and an attribute the declaration leaves out is the server's.
func TestCompareWithDatabaseInfo_ComparesTheDatabasesOfAWholeServer_HappyPath(t *testing.T) {
	tests := []struct {
		name         string
		dialect      string
		r1           schemamodel.Schema
		wantModified []difftypes.SchemaChange
	}{
		{
			name:    "MySQL, a collation that differs",
			dialect: platform.MySQL,
			r1:      schemamodel.Schema{Charset: "latin1", Collate: "latin1_swedish_ci"},
			wantModified: []difftypes.SchemaChange{{
				Name: "r1", Charset: "latin1", Collate: "latin1_swedish_ci",
				CurrentCharset: "utf8mb4", CurrentCollate: "utf8mb4_0900_ai_ci",
			}},
		},
		{
			name:    "MariaDB, the same attributes in another case",
			dialect: platform.MariaDB,
			r1:      schemamodel.Schema{Charset: "UTF8MB4", Collate: "UTF8MB4_0900_AI_CI"},
		},
		{
			name:    "MySQL, no attributes declared",
			dialect: platform.MySQL,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff, err := schemadiff.CompareWithDatabaseInfo(
				t.Context(), declaredDatabases(test.r1), serverDatabases(),
				catalog.ServerInfo{Dialect: test.dialect, WholeServer: true}, nil, must.Must(builtin.New()),
			)

			c.Assert(err, qt.IsNil)
			c.Assert(diff.SchemasAdded, qt.DeepEquals, []schemamodel.Schema{{Name: "r9", Charset: "utf8mb4", Collate: "utf8mb4_bin"}})
			c.Assert(diff.SchemasRemoved, qt.DeepEquals, []string{"r3"})
			c.Assert(diff.SchemasModified, qt.DeepEquals, test.wantModified)
			c.Assert(diff.HasChanges(), qt.IsTrue)
		})
	}
}

// TestCompareWithDatabaseInfo_ComparesNoDatabasesWithoutAWholeServer is the
// control: a connection to one database and a server described without a
// connection plan no database, whatever the two sides declare.
func TestCompareWithDatabaseInfo_ComparesNoDatabasesWithoutAWholeServer(t *testing.T) {
	tests := []struct {
		name string
		info catalog.ServerInfo
	}{
		{name: "a connection to one MySQL database", info: catalog.ServerInfo{Dialect: platform.MySQL, Schema: "r1"}},
		{name: "a MySQL server described without a connection", info: catalog.ServerInfo{Dialect: platform.MySQL}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff, err := schemadiff.CompareWithDatabaseInfo(
				t.Context(), declaredDatabases(schemamodel.Schema{}), serverDatabases(), test.info, nil, must.Must(builtin.New()),
			)

			c.Assert(err, qt.IsNil)
			c.Assert(diff.SchemasAdded, qt.IsNil)
			c.Assert(diff.SchemasRemoved, qt.IsNil)
			c.Assert(diff.SchemasModified, qt.IsNil)
		})
	}
}

// TestCompareWithDatabaseInfo_DeclaresTheDatabaseOfADesiredTable reads a
// database a desired table is in as declared, with no schema block naming it:
// r1, which the server holds, is kept, and r4, which it does not, is created
// before the table in it. Dropped instead, r1 would take the table with it.
func TestCompareWithDatabaseInfo_DeclaresTheDatabaseOfADesiredTable(t *testing.T) {
	c := qt.New(t)
	desired := &schemamodel.Database{Tables: []schemamodel.Table{
		{Name: "t", Schema: "r1"},
		{Name: "v", Schema: "r4"},
	}}

	diff, err := schemadiff.CompareWithDatabaseInfo(
		t.Context(), desired, serverDatabases(), catalog.ServerInfo{Dialect: platform.MySQL, WholeServer: true}, nil, must.Must(builtin.New()),
	)

	c.Assert(err, qt.IsNil)
	c.Assert(diff.SchemasAdded, qt.DeepEquals, []schemamodel.Schema{{Name: "r4"}})
	c.Assert(diff.SchemasRemoved, qt.DeepEquals, []string{"r3"})
	c.Assert(diff.SchemasModified, qt.IsNil)
}

// TestCompareWithDatabaseInfo_KeepsADatabaseOfAView keeps the database r3 when
// the desired state places an object of any kind in it, and creates r4 for one
// the server does not hold. Counted by tables and sequences alone, the plan
// drops r3 with the object in it.
func TestCompareWithDatabaseInfo_KeepsADatabaseOfAView(t *testing.T) {
	tests := []struct {
		name  string
		place func(database string, desired *schemamodel.Database)
	}{
		{name: "a view", place: func(database string, desired *schemamodel.Database) {
			desired.Views = append(desired.Views, schemamodel.View{Name: database + ".v", Body: "SELECT 1 AS x"})
		}},
		{name: "a function", place: func(database string, desired *schemamodel.Database) {
			desired.Functions = append(desired.Functions, schemamodel.Function{Name: database + ".f", Returns: "INT", Body: "RETURN 1"})
		}},
		{name: "a procedure", place: func(database string, desired *schemamodel.Database) {
			desired.Functions = append(desired.Functions, schemamodel.Function{Name: database + ".p", Kind: "procedure", Body: "SELECT 1"})
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired := &schemamodel.Database{Schemas: []schemamodel.Schema{{Name: "r1"}}}
			test.place("r3", desired)
			test.place("r4", desired)

			diff, err := schemadiff.CompareWithDatabaseInfo(
				t.Context(), desired, serverDatabases(), catalog.ServerInfo{Dialect: platform.MySQL, WholeServer: true}, nil, must.Must(builtin.New()),
			)

			c.Assert(err, qt.IsNil)
			c.Assert(diff.SchemasAdded, qt.DeepEquals, []schemamodel.Schema{{Name: "r4"}})
			c.Assert(diff.SchemasRemoved, qt.IsNil)
		})
	}
}

// TestCompareWithDatabaseInfo_ComparesTheDatabasesOfAWholeServer_FailurePath
// refuses a desired object that names no database. Compared with a whole
// server it would be created where no database is selected, which the server
// refuses, and the object it stands for would be dropped; the pinned community
// binary v1.3.0 refuses an HCL table without a schema, measured on MySQL
// 8.4.11.
func TestCompareWithDatabaseInfo_ComparesTheDatabasesOfAWholeServer_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		desired *schemamodel.Database
		wantErr string
	}{
		{
			name:    "a table",
			desired: &schemamodel.Database{Schemas: []schemamodel.Schema{{Name: "r1"}}, Tables: []schemamodel.Table{{Name: "t"}}},
			wantErr: `the desired table "t" names no database, and a MySQL or MariaDB URL naming no database is compared as a whole server, .*`,
		},
		{
			name:    "a sequence",
			desired: &schemamodel.Database{Schemas: []schemamodel.Schema{{Name: "r1"}}, Sequences: []schemamodel.Sequence{{Name: "s"}}},
			wantErr: `the desired sequence "s" names no database, .*`,
		},
		{
			name:    "a view",
			desired: &schemamodel.Database{Schemas: []schemamodel.Schema{{Name: "r1"}}, Views: []schemamodel.View{{Name: "v", Body: "SELECT 1"}}},
			wantErr: `the desired view "v" names no database, .*`,
		},
		{
			name:    "a function",
			desired: &schemamodel.Database{Schemas: []schemamodel.Schema{{Name: "r1"}}, Functions: []schemamodel.Function{{Name: "f", Returns: "INT", Body: "RETURN 1"}}},
			wantErr: `the desired function "f" names no database, .*`,
		},
		{
			name:    "a procedure",
			desired: &schemamodel.Database{Schemas: []schemamodel.Schema{{Name: "r1"}}, Functions: []schemamodel.Function{{Name: "p", Kind: "procedure", Body: "SELECT 1"}}},
			wantErr: `the desired procedure "p" names no database, .*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff, err := schemadiff.CompareWithDatabaseInfo(
				t.Context(), test.desired, serverDatabases(), catalog.ServerInfo{Dialect: platform.MariaDB, WholeServer: true}, nil, must.Must(builtin.New()),
			)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(diff, qt.IsNil)
		})
	}
}

// selectedDatabase is a read of the one database r1 a connection selected,
// which holds the character set utf8mb4.
func selectedDatabase() *catalog.Database {
	return &catalog.Database{CurrentDatabase: "r1", CurrentCharset: "utf8mb4", CurrentCollate: "utf8mb4_0900_ai_ci"}
}

// TestCompareWithDatabaseInfo_ComparesTheSelectedDatabase compares a
// declaration of the database a connection selected with that database. A
// declared character set or collation that differs is changed, as for a
// database of a whole server; without the comparison a declaration whose only
// change is the database's character set reads as synced (stokaro/ptah#6665).
// An attribute the declaration leaves out is the server's, and a schema of
// another name is not this database.
func TestCompareWithDatabaseInfo_ComparesTheSelectedDatabase(t *testing.T) {
	tests := []struct {
		name         string
		dialect      string
		declared     schemamodel.Schema
		wantModified []difftypes.SchemaChange
	}{
		{
			name:     "MySQL, a character set that differs",
			dialect:  platform.MySQL,
			declared: schemamodel.Schema{Name: "r1", Charset: "latin1"},
			wantModified: []difftypes.SchemaChange{{
				Name: "r1", Charset: "latin1", CurrentCharset: "utf8mb4", CurrentCollate: "utf8mb4_0900_ai_ci",
			}},
		},
		{
			name:     "MariaDB, a collation that differs",
			dialect:  platform.MariaDB,
			declared: schemamodel.Schema{Name: "r1", Collate: "utf8mb4_bin"},
			wantModified: []difftypes.SchemaChange{{
				Name: "r1", Collate: "utf8mb4_bin", CurrentCharset: "utf8mb4", CurrentCollate: "utf8mb4_0900_ai_ci",
			}},
		},
		{
			name:     "MySQL, the same attributes in another case",
			dialect:  platform.MySQL,
			declared: schemamodel.Schema{Name: "r1", Charset: "UTF8MB4", Collate: "UTF8MB4_0900_AI_CI"},
		},
		{
			name:     "MySQL, no attributes declared",
			dialect:  platform.MySQL,
			declared: schemamodel.Schema{Name: "r1"},
		},
		{
			name:     "MySQL, a schema of another name",
			dialect:  platform.MySQL,
			declared: schemamodel.Schema{Name: "r2", Charset: "latin1"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired := &schemamodel.Database{Schemas: []schemamodel.Schema{test.declared}}

			diff, err := schemadiff.CompareWithDatabaseInfo(
				t.Context(), desired, selectedDatabase(), catalog.ServerInfo{Dialect: test.dialect, Schema: "r1"}, nil, must.Must(builtin.New()),
			)

			c.Assert(err, qt.IsNil)
			c.Assert(diff.SchemasModified, qt.DeepEquals, test.wantModified)
			c.Assert(diff.SchemasAdded, qt.IsNil)
			c.Assert(diff.SchemasRemoved, qt.IsNil)
		})
	}
}

// TestCompareWithDatabaseInfo_ReadsADatabaseCharsetAlias compares a declared
// character set or collation written with an alias such as utf8 as the name
// the server stores it under: on MySQL a declared utf8 is the utf8mb3 a
// database holds, and utf8_general_ci its utf8mb3_general_ci. The server's
// own answer wins over the descriptor's, so on a MariaDB whose old_mode
// leaves out UTF8_IS_UTF8MB3 a declared utf8 is utf8mb4, and a database of
// utf8mb3 changes. Read as written, a database declared utf8 is altered on
// every apply.
func TestCompareWithDatabaseInfo_ReadsADatabaseCharsetAlias(t *testing.T) {
	tests := []struct {
		name         string
		dialect      string
		wholeServer  bool
		aliases      map[string]string
		declared     schemamodel.Schema
		wantModified []difftypes.SchemaChange
	}{
		{
			name:     "MySQL, the selected database, a character set alias",
			dialect:  platform.MySQL,
			declared: schemamodel.Schema{Name: "r1", Charset: "utf8"},
		},
		{
			name:     "MySQL, the selected database, a collation named after the alias",
			dialect:  platform.MySQL,
			declared: schemamodel.Schema{Name: "r1", Charset: "UTF8", Collate: "utf8_general_ci"},
		},
		{
			name:        "MariaDB, a database of a whole server, a character set alias",
			dialect:     platform.MariaDB,
			wholeServer: true,
			declared:    schemamodel.Schema{Name: "r1", Charset: "utf8"},
		},
		{
			name:     "MariaDB, the server's alias",
			dialect:  platform.MariaDB,
			aliases:  map[string]string{"utf8": "utf8mb4"},
			declared: schemamodel.Schema{Name: "r1", Charset: "utf8"},
			wantModified: []difftypes.SchemaChange{{
				Name: "r1", Charset: "utf8", CurrentCharset: "utf8mb3", CurrentCollate: "utf8mb3_general_ci",
			}},
		},
		{
			name:        "MariaDB, a database of a whole server, the server's alias",
			dialect:     platform.MariaDB,
			wholeServer: true,
			aliases:     map[string]string{"utf8": "utf8mb4"},
			declared:    schemamodel.Schema{Name: "r1", Charset: "utf8"},
			wantModified: []difftypes.SchemaChange{{
				Name: "r1", Charset: "utf8", CurrentCharset: "utf8mb3", CurrentCollate: "utf8mb3_general_ci",
			}},
		},
		{
			name:     "MySQL, a collation of another character set",
			dialect:  platform.MySQL,
			declared: schemamodel.Schema{Name: "r1", Collate: "utf8mb4_bin"},
			wantModified: []difftypes.SchemaChange{{
				Name: "r1", Collate: "utf8mb4_bin", CurrentCharset: "utf8mb3", CurrentCollate: "utf8mb3_general_ci",
			}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			current := &catalog.Database{
				CurrentDatabase: "r1", CurrentCharset: "utf8mb3", CurrentCollate: "utf8mb3_general_ci",
				Schemas:        []catalog.Schema{{Name: "r1", Charset: "utf8mb3", Collate: "utf8mb3_general_ci"}},
				CharsetAliases: test.aliases,
			}
			desired := &schemamodel.Database{Schemas: []schemamodel.Schema{test.declared}}

			diff, err := schemadiff.CompareWithDatabaseInfo(
				t.Context(), desired, current,
				catalog.ServerInfo{Dialect: test.dialect, Schema: "r1", WholeServer: test.wholeServer}, nil, must.Must(builtin.New()),
			)

			c.Assert(err, qt.IsNil)
			c.Assert(diff.SchemasModified, qt.DeepEquals, test.wantModified)
		})
	}
}
