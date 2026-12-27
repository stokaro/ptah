package sqlschema_test

import (
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/core/sqlext"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/sqlschema"
)

// declaredText is the part of a field these tests compare.
type declaredText struct {
	Name               string
	Type               string
	TypeIsDeclaredText bool
}

func declaredTexts(database schemamodel.Database) []declaredText {
	got := make([]declaredText, 0, len(database.Fields))
	for _, field := range database.Fields {
		got = append(got, declaredText{Name: field.Name, Type: field.Type, TypeIsDeclaredText: field.TypeIsDeclaredText})
	}
	return got
}

// TestReadWith_EngineTypeNames_HappyPath reads a SQL Server document in the
// server's own types: each column a table declares, adds or restates is
// marked as a type of the engine's own, so it is written and compared as it
// stands. Without the mark varchar(20) is the portable name the renderer
// writes as NVARCHAR(20) (stokaro/ptah#7372).
func TestReadWith_EngineTypeNames_HappyPath(t *testing.T) {
	c := qt.New(t)
	const document = "CREATE TABLE t (id int NOT NULL PRIMARY KEY, s varchar(20) NULL, at timestamp);\n" +
		"ALTER TABLE t ADD c char(5) NULL;\n" +
		"ALTER TABLE t ALTER COLUMN s varchar(30) NULL;\n"

	database, _, err := sqlschema.ReadWith(c.Context(), []byte(document), platform.SQLServer, nil,
		sqlschema.Options{Owners: sqlext.None(), TypeNames: sqlschema.EngineTypeNames})

	c.Assert(err, qt.IsNil)
	c.Assert(declaredTexts(database), qt.DeepEquals, []declaredText{
		{Name: "id", Type: "int", TypeIsDeclaredText: true},
		{Name: "s", Type: "varchar(30)", TypeIsDeclaredText: true},
		{Name: "at", Type: "timestamp", TypeIsDeclaredText: true},
		{Name: "c", Type: "char(5)", TypeIsDeclaredText: true},
	})
}

// TestReadWith_PortableTypeNames_HappyPath reads the same kind of document as
// portable names, the native reading and the zero value, and as engine types
// for an engine whose renderer maps no portable names: no column is marked, so
// each is written through the dialect's mapping.
func TestReadWith_PortableTypeNames_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		dialect   string
		typeNames sqlschema.TypeNames
	}{
		{name: "SQL Server read as portable names", dialect: platform.SQLServer, typeNames: sqlschema.PortableTypeNames},
		{name: "PostgreSQL read as engine types", dialect: platform.Postgres, typeNames: sqlschema.EngineTypeNames},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			const document = "CREATE TABLE t (id int NOT NULL PRIMARY KEY, s varchar(20) NULL, f boolean NULL);\n"

			database, _, err := sqlschema.ReadWith(c.Context(), []byte(document), test.dialect, nil,
				sqlschema.Options{Owners: sqlext.None(), TypeNames: test.typeNames})

			c.Assert(err, qt.IsNil)
			c.Assert(declaredTexts(database), qt.DeepEquals, []declaredText{
				{Name: "id", Type: "int"}, {Name: "s", Type: "varchar(20)"}, {Name: "f", Type: "boolean"},
			})
		})
	}
}

// TestReadWith_EngineTypeNames_FailurePath refuses a portable name SQL Server
// has no type of, wherever the document declares the column, naming the type
// a portable reading writes for it and the line and column the type is
// written at. Sent as written, the server refuses the CREATE TABLE after the
// plan has started. Named at the start of the statement, a column on line 6
// was reported on line 3 (stokaro/ptah#7487).
func TestReadWith_EngineTypeNames_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		document string
		want     string
	}{
		{
			name:     "boolean in CREATE TABLE",
			document: "CREATE TABLE t (id int NOT NULL PRIMARY KEY, f boolean NULL);\n",
			want:     `line 1, column 48: unsupported feature: column "f" declares type "boolean", which SQL Server does not have; .* so declare BIT`,
		},
		{
			name:     "boolean lines below its statement",
			document: "-- a table\n\nCREATE TABLE t (\n  id int NOT NULL PRIMARY KEY,\n  s varchar(20) NULL,\n  f   boolean NULL\n);\n",
			want:     `line 6, column 7: unsupported feature: column "f" declares type "boolean", .* so declare BIT`,
		},
		{
			name:     "serial added",
			document: "CREATE TABLE t (id int NOT NULL PRIMARY KEY);\nALTER TABLE t ADD n serial;\n",
			want:     `line 2, column 21: unsupported feature: column "n" declares type "serial", .* so declare INT IDENTITY\(1,1\)`,
		},
		{
			name:     "timestamptz restated",
			document: "CREATE TABLE t (id int NOT NULL PRIMARY KEY, at datetime2 NULL);\nALTER TABLE t ALTER COLUMN at timestamptz NULL;\n",
			want:     `line 2, column 31: unsupported feature: column "at" declares type "timestamptz", .* so declare DATETIMEOFFSET`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.ReadWith(c.Context(), []byte(test.document), platform.SQLServer, nil,
				sqlschema.Options{Owners: sqlext.None(), TypeNames: sqlschema.EngineTypeNames})

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(database.Fields, qt.HasLen, 0)
		})
	}
}

// nullability is the part of a field the nullability tests compare.
type nullability struct {
	Name     string
	Nullable bool
}

// TestRead_SQLServerNotNullByDefault_HappyPath reads the columns SQL Server
// builds NOT NULL unless they say NULL: rowversion and sysname under either
// reading, and timestamp where it is the server's rowversion. Measured on SQL
// Server 2025, CREATE TABLE p (a rowversion, b sysname) builds both NOT NULL.
// Read as nullable, the next plan wrote ALTER COLUMN [a] rowversion NULL,
// which the server refuses with Msg 4927 (stokaro/ptah#7460). A column that
// says NULL, and a portable timestamp, which is DATETIME2, stay nullable.
func TestRead_SQLServerNotNullByDefault_HappyPath(t *testing.T) {
	const document = "CREATE TABLE t (id int NOT NULL PRIMARY KEY, a rowversion, b sysname, c sysname NULL, d timestamp, e int);\n"
	tests := []struct {
		name      string
		typeNames sqlschema.TypeNames
		want      []nullability
	}{
		{
			name: "engine types", typeNames: sqlschema.EngineTypeNames,
			want: []nullability{{"id", false}, {"a", false}, {"b", false}, {"c", true}, {"d", false}, {"e", true}},
		},
		{
			name: "portable names", typeNames: sqlschema.PortableTypeNames,
			want: []nullability{{"id", false}, {"a", false}, {"b", false}, {"c", true}, {"d", true}, {"e", true}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.ReadWith(c.Context(), []byte(document), platform.SQLServer, nil,
				sqlschema.Options{Owners: sqlext.None(), TypeNames: test.typeNames})

			c.Assert(err, qt.IsNil)
			got := make([]nullability, 0, len(database.Fields))
			for _, field := range database.Fields {
				got = append(got, nullability{Name: field.Name, Nullable: field.Nullable})
			}
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestReadWith_OwnTypeNames_HappyPath reads a ClickHouse document: JSON and
// Time are types of ClickHouse's own there under both readings of a type name,
// in a table, an added column and a restated one, while every other name keeps
// the portable reading. Without the mark a file exported from a database plans
// to rewrite its JSON columns as String (stokaro/ptah#7605).
func TestReadWith_OwnTypeNames_HappyPath(t *testing.T) {
	for _, typeNames := range []sqlschema.TypeNames{sqlschema.PortableTypeNames, sqlschema.EngineTypeNames} {
		t.Run(fmt.Sprint(typeNames), func(t *testing.T) {
			c := qt.New(t)
			const document = "CREATE TABLE t (id UInt64, a JSON, b json(max_dynamic_paths = 4, `x.y` UInt32), c JSONB, d DATETIME, e Time) " +
				"ENGINE = MergeTree ORDER BY id;\n" +
				"ALTER TABLE t ADD COLUMN f JSON;\n"

			database, _, err := sqlschema.ReadWith(c.Context(), []byte(document), platform.ClickHouse, nil,
				sqlschema.Options{Owners: builtintest.Runtime().SQL(), TypeNames: typeNames})

			c.Assert(err, qt.IsNil)
			c.Assert(declaredTexts(database), qt.DeepEquals, []declaredText{
				{Name: "id", Type: "UInt64"},
				{Name: "a", Type: "JSON", TypeIsDeclaredText: true},
				{Name: "b", Type: "json(max_dynamic_paths = 4, `x.y` UInt32)", TypeIsDeclaredText: true},
				{Name: "c", Type: "JSONB"},
				{Name: "d", Type: "DATETIME"},
				{Name: "e", Type: "Time", TypeIsDeclaredText: true},
				{Name: "f", Type: "JSON", TypeIsDeclaredText: true},
			})
		})
	}
}

// TestReadWith_OwnTypeNamesInATypeChange_HappyPath reads a column whose type an
// ALTER COLUMN states. The mark follows the type the column ends with, so the
// column is the one a CREATE TABLE of the final type declares.
func TestReadWith_OwnTypeNamesInATypeChange_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		dialect  string
		document string
		want     declaredText
	}{
		{
			name:    "to a type of ClickHouse's own",
			dialect: platform.ClickHouse,
			document: "CREATE TABLE t (j Int32) ENGINE = MergeTree ORDER BY tuple();\n" +
				"ALTER TABLE t ALTER COLUMN j TYPE JSON;",
			want: declaredText{Name: "j", Type: "JSON", TypeIsDeclaredText: true},
		},
		{
			name:    "to a type of ClickHouse's own, with arguments",
			dialect: platform.ClickHouse,
			document: "CREATE TABLE t (j JSON) ENGINE = MergeTree ORDER BY tuple();\n" +
				"ALTER TABLE t ALTER COLUMN j TYPE JSON(max_dynamic_paths = 4);",
			want: declaredText{Name: "j", Type: "JSON(max_dynamic_paths = 4)", TypeIsDeclaredText: true},
		},
		{
			name:    "from a type of ClickHouse's own to a portable name",
			dialect: platform.ClickHouse,
			document: "CREATE TABLE t (j JSON) ENGINE = MergeTree ORDER BY tuple();\n" +
				"ALTER TABLE t ALTER COLUMN j TYPE TEXT;",
			want: declaredText{Name: "j", Type: "TEXT"},
		},
		{
			name:     "JSON on an engine that reads it as the portable name",
			dialect:  platform.Postgres,
			document: "CREATE TABLE t (j text);\nALTER TABLE t ALTER COLUMN j TYPE JSON;",
			want:     declaredText{Name: "j", Type: "JSON"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.ReadWith(c.Context(), []byte(test.document), test.dialect, nil,
				sqlschema.Options{Owners: builtintest.Runtime().SQL()})

			c.Assert(err, qt.IsNil)
			c.Assert(declaredTexts(database), qt.DeepEquals, []declaredText{test.want})
		})
	}
}

func TestReadWith_AlterTypeUsesNewTypeSpelling(t *testing.T) {
	c := qt.New(t)
	document := "CREATE TABLE t (id UInt64, becoming_json Int32, becoming_portable JSON) ENGINE = MergeTree ORDER BY id;\n" +
		"ALTER TABLE t ALTER COLUMN becoming_json TYPE JSON;\n" +
		"ALTER TABLE t ALTER COLUMN becoming_portable TYPE DATETIME;"

	database, _, err := sqlschema.ReadWith(t.Context(), []byte(document), platform.ClickHouse, nil,
		sqlschema.Options{Owners: builtintest.Runtime().SQL()})

	c.Assert(err, qt.IsNil)
	c.Assert(declaredTexts(database), qt.DeepEquals, []declaredText{
		{Name: "id", Type: "UInt64"},
		{Name: "becoming_json", Type: "JSON", TypeIsDeclaredText: true},
		{Name: "becoming_portable", Type: "DATETIME"},
	})
}
