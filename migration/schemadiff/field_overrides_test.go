package schemadiff_test

import (
	"maps"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/goschema"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/migration/schemadiff"
)

// overriddenField is a table whose column v is declared in Go with attributes.
func overriddenField(c *qt.C, attributes string) *schemamodel.Database {
	c.Helper()
	database, err := goschema.ParseSource(builtintest.Annotations(), "entities.go", `package entities

//ptah:schema:table name="t"
type T struct {
	//ptah:schema:field name="id" type="BIGINT" primary="true" not_null="true"
	ID int64
	//ptah:schema:field name="v" not_null="true" `+attributes+`
	V string
}
`)
	c.Assert(err, qt.IsNil)
	return &database
}

// overriddenFieldDiffs compares the column v, declared in Go with attributes,
// with a table whose column v is held, and returns the column changes. A nil
// held compares the declaration with itself, as a diff of two sources does.
func overriddenFieldDiffs(c *qt.C, dialect, attributes string, held *catalog.Column) []difftypes.ColumnDiff {
	c.Helper()
	runtime := builtintest.Runtime()
	current, err := goschematodb.ToDBSchema(c.Context(), overriddenField(c, attributes), dialect, runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(current.Tables, qt.HasLen, 1)
	for i := range current.Tables[0].Columns {
		column := &current.Tables[0].Columns[i]
		if held != nil && column.Name == held.Name {
			held.OrdinalPosition = column.OrdinalPosition
			*column = *held
		}
	}
	diff, err := schemadiff.CompareWithDatabaseInfo(c.Context(), overriddenField(c, attributes), current, catalog.ServerInfo{Dialect: dialect}, nil, runtime)
	c.Assert(err, qt.IsNil)
	var columns []difftypes.ColumnDiff
	for _, table := range diff.TablesModified {
		columns = append(columns, table.ColumnsModified...)
	}
	return columns
}

// overriddenFieldChanges returns the changes of the column of
// [overriddenFieldDiffs] by what they change.
func overriddenFieldChanges(c *qt.C, dialect, attributes string, held *catalog.Column) map[string]string {
	c.Helper()
	changes := make(map[string]string)
	for _, column := range overriddenFieldDiffs(c, dialect, attributes, held) {
		maps.Copy(changes, column.Changes)
	}
	return changes
}

// TestCompare_ReadsTheValuesAFieldOverrides compares a column by the values its
// platform overrides give it, which are the ones the renderer writes. Compared
// by the declared ones, the column a declaration just created plans a change on
// every run.
func TestCompare_ReadsTheValuesAFieldOverrides(t *testing.T) {
	tests := []struct {
		name       string
		dialect    string
		attributes string
		held       *catalog.Column
		want       map[string]string
	}{
		{
			name: "the overridden type is held", dialect: "sqlite", attributes: `type="TEXT" platform.sqlite.type="INTEGER"`,
			held: &catalog.Column{Name: "v", DataType: "INTEGER", ColumnType: "INTEGER", TypeIsDeclaredText: true, IsNullable: "NO"},
			want: make(map[string]string),
		},
		{
			name: "the declared type is held", dialect: "sqlite", attributes: `type="TEXT" platform.sqlite.type="INTEGER"`,
			held: &catalog.Column{Name: "v", DataType: "TEXT", ColumnType: "TEXT", TypeIsDeclaredText: true, IsNullable: "NO"},
			want: map[string]string{"type": "TEXT -> INTEGER"},
		},
		{
			name: "another engine's override", dialect: "sqlite", attributes: `type="TEXT" platform.mysql.type="INTEGER"`,
			held: &catalog.Column{Name: "v", DataType: "TEXT", ColumnType: "TEXT", TypeIsDeclaredText: true, IsNullable: "NO"},
			want: make(map[string]string),
		},
		{
			name: "the overridden default is held", dialect: "postgres", attributes: `type="INTEGER" default="1" platform.postgres.default="2"`,
			held: &catalog.Column{Name: "v", DataType: "integer", ColumnDefault: new("2"), IsNullable: "NO"},
			want: make(map[string]string),
		},
		{
			name: "MySQL holds the type and the attribute apart", dialect: "mysql", attributes: `type="SERIAL" platform.mysql.type="INT AUTO_INCREMENT"`,
			held: &catalog.Column{Name: "v", DataType: "int", ColumnType: "int", IsNullable: "NO", IsAutoIncrement: true},
			want: make(map[string]string),
		},
		{
			name: "MySQL holds the type without the attribute", dialect: "mysql", attributes: `type="SERIAL" platform.mysql.type="INT AUTO_INCREMENT"`,
			held: &catalog.Column{Name: "v", DataType: "int", ColumnType: "int", IsNullable: "NO"},
			want: map[string]string{"auto_increment": "false -> true"},
		},
		{
			name: "MariaDB holds the column of a character set", dialect: "mariadb", attributes: `type="TEXT" platform.mariadb.type="VARCHAR(30) CHARACTER SET ascii"`,
			held: &catalog.Column{Name: "v", DataType: "varchar", ColumnType: "varchar(30)", CharacterMaxLength: new(30), IsNullable: "NO", EffectiveCollate: "ascii_general_ci"},
			want: make(map[string]string),
		},
		{
			name: "another collation of the character set", dialect: "mysql", attributes: `type="TEXT" platform.mysql.type="VARCHAR(30) CHARACTER SET ascii"`,
			held: &catalog.Column{Name: "v", DataType: "varchar", ColumnType: "varchar(30)", CharacterMaxLength: new(30), IsNullable: "NO", EffectiveCollate: "ascii_bin"},
			want: map[string]string{"collation": "ascii_bin -> ascii_general_ci"},
		},
		{
			name: "a short collation of another character set", dialect: "mariadb",
			attributes: `type="TEXT" platform.mariadb.type="VARCHAR(30) CHARACTER SET utf8mb4 COLLATE uca1400_ai_ci"`,
			held:       &catalog.Column{Name: "v", DataType: "varchar", ColumnType: "varchar(30)", CharacterMaxLength: new(30), IsNullable: "NO", EffectiveCollate: "utf8mb3_uca1400_ai_ci"},
			want:       map[string]string{"collation": "utf8mb3_uca1400_ai_ci -> utf8mb4_uca1400_ai_ci"},
		},
		{
			name: "a source with a character set compared with itself", dialect: "mysql",
			attributes: `type="TEXT" platform.mysql.type="VARCHAR(30) CHARACTER SET ascii"`,
			want:       make(map[string]string),
		},
		{
			name: "another character set is held", dialect: "mysql", attributes: `type="TEXT" platform.mysql.type="VARCHAR(30) CHARACTER SET latin1"`,
			held: &catalog.Column{Name: "v", DataType: "varchar", ColumnType: "varchar(30)", CharacterMaxLength: new(30), IsNullable: "NO", EffectiveCollate: "ascii_general_ci"},
			want: map[string]string{"collation": "ascii_general_ci -> latin1_swedish_ci"},
		},
		{
			name: "a type with a default behind it", dialect: "postgres", attributes: `type="INTEGER" platform.postgres.type="INTEGER DEFAULT 5"`,
			held: &catalog.Column{Name: "v", DataType: "integer", ColumnDefault: new("5"), IsNullable: "NO"},
			want: map[string]string{"default_expr": "5 -> ", "type": "integer -> integer default 5"},
		},
		{
			name: "SQL Server holds an identity", dialect: "sqlserver", attributes: `type="SERIAL" platform.sqlserver.type="INT IDENTITY(1,1)"`,
			held: &catalog.Column{Name: "v", DataType: "int", ColumnType: "int", IsNullable: "NO", IsAutoIncrement: true},
			want: make(map[string]string),
		},
		{
			name: "PostgreSQL holds an identity", dialect: "postgres", attributes: `type="SERIAL" platform.postgres.type="BIGINT GENERATED BY DEFAULT AS IDENTITY"`,
			held: &catalog.Column{Name: "v", DataType: "bigint", IsNullable: "NO", IdentityGeneration: "BY DEFAULT"},
			want: make(map[string]string),
		},
		{
			name: "PostgreSQL holds an identity of the other kind", dialect: "postgres", attributes: `type="SERIAL" platform.postgres.type="BIGINT GENERATED ALWAYS AS IDENTITY"`,
			held: &catalog.Column{Name: "v", DataType: "bigint", IsNullable: "NO", IdentityGeneration: "BY DEFAULT"},
			want: map[string]string{"identity": "BY_DEFAULT -> ALWAYS"},
		},
		{
			name: "ClickHouse holds the JSON the override names", dialect: "clickhouse", attributes: `type="JSON" platform.clickhouse.type="JSON"`,
			held: &catalog.Column{Name: "v", DataType: "JSON", ColumnType: "JSON", TypeIsDeclaredText: true, IsNullable: "NO"},
			want: make(map[string]string),
		},
		{
			name: "ClickHouse holds a String under the same override", dialect: "clickhouse", attributes: `type="JSON" platform.clickhouse.type="JSON"`,
			held: &catalog.Column{Name: "v", DataType: "String", ColumnType: "String", TypeIsDeclaredText: true, IsNullable: "NO"},
			want: map[string]string{"type": "String -> JSON"},
		},
		{
			name: "a portable JSON is a String", dialect: "clickhouse", attributes: `type="JSON"`,
			held: &catalog.Column{Name: "v", DataType: "String", ColumnType: "String", TypeIsDeclaredText: true, IsNullable: "NO"},
			want: make(map[string]string),
		},
		{
			name: "a MySQL source compared with itself", dialect: "mysql",
			attributes: `type="SERIAL" platform.mysql.type="INT AUTO_INCREMENT"`,
			want:       make(map[string]string),
		},
		{
			name: "MySQL holds the column of its own SERIAL", dialect: "mysql", attributes: `type="BIGINT" platform.mysql.type="SERIAL"`,
			held: &catalog.Column{Name: "v", DataType: "bigint", ColumnType: "bigint unsigned", IsNullable: "NO", IsAutoIncrement: true, IsUnique: true},
			want: make(map[string]string),
		},
		{
			name: "MySQL holds an integer under its own SERIAL", dialect: "mysql", attributes: `type="BIGINT" platform.mysql.type="SERIAL NOT NULL"`,
			held: &catalog.Column{Name: "v", DataType: "int", ColumnType: "int", IsNullable: "NO"},
			want: map[string]string{"type": "integer -> integer unsigned", "auto_increment": "false -> true"},
		},
		{
			name: "SQLite holds a text shared with MySQL", dialect: "sqlite", attributes: `type="VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin"`,
			held: &catalog.Column{Name: "v", DataType: "TEXT", ColumnType: "TEXT", TypeIsDeclaredText: true, IsNullable: "NO"},
			want: make(map[string]string),
		},
		{
			name: "a source compared with itself", dialect: "clickhouse", attributes: `type="JSON" platform.clickhouse.type="JSON"`,
			want: make(map[string]string),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(overriddenFieldChanges(c, test.dialect, test.attributes, test.held), qt.DeepEquals, test.want)
		})
	}
}

// TestCompare_ReadsATypeApartOnBothSides compares two sources whose column v is
// declared with an attribute behind the type. The CHECK MariaDB gives a JSON
// column, and the UNIQUE key of MySQL's SERIAL, are declared by the type on each
// side: read on one alone, the plan drops them.
func TestCompare_ReadsATypeApartOnBothSides(t *testing.T) {
	tests := []struct {
		dialect    string
		attributes string
	}{
		{"mariadb", `type="JSON" platform.mariadb.type="JSON NOT NULL"`},
		{"mysql", `type="BIGINT" platform.mysql.type="SERIAL"`},
		{"mysql", `type="BIGINT" platform.mysql.type="SERIAL NOT NULL"`},
		{"sqlserver", `type="BIGINT" platform.sqlserver.type="TEXT NOT NULL"`},
	}
	for _, test := range tests {
		t.Run(test.dialect+" "+test.attributes, func(t *testing.T) {
			c := qt.New(t)
			runtime := builtintest.Runtime()
			current, err := goschematodb.ToDBSchema(c.Context(), overriddenField(c, test.attributes), test.dialect, runtime)
			c.Assert(err, qt.IsNil)

			diff, err := schemadiff.CompareWithDatabaseInfo(
				c.Context(), overriddenField(c, test.attributes), current, catalog.ServerInfo{Dialect: test.dialect}, nil, runtime,
			)

			c.Assert(err, qt.IsNil)
			c.Assert(diff.HasChanges(), qt.IsFalse, qt.Commentf("%+v", diff))
		})
	}
}

// TestCompare_TellsASQLServerTypeFromThePortableOneOfItsName compares a source
// that declares a portable TEXT, an NVARCHAR(MAX) on SQL Server, with one that
// names SQL Server's own.
func TestCompare_TellsASQLServerTypeFromThePortableOneOfItsName(t *testing.T) {
	c := qt.New(t)
	runtime := builtintest.Runtime()
	current, err := goschematodb.ToDBSchema(c.Context(), overriddenField(c, `type="TEXT"`), "sqlserver", runtime)
	c.Assert(err, qt.IsNil)

	diff, err := schemadiff.CompareWithDatabaseInfo(
		c.Context(), overriddenField(c, `type="TEXT" platform.sqlserver.type="TEXT NOT NULL"`), current,
		catalog.ServerInfo{Dialect: "sqlserver"}, nil, runtime,
	)

	c.Assert(err, qt.IsNil)
	c.Assert(diff.TablesModified, qt.HasLen, 1)
	c.Assert(diff.TablesModified[0].ColumnsModified, qt.HasLen, 1)
	c.Assert(diff.TablesModified[0].ColumnsModified[0].Changes, qt.DeepEquals, map[string]string{"type": "varchar -> text"})
}

// TestCompare_HandsThePlanTheAttributesOfAType compares a column whose type
// names an attribute the held column has otherwise. A plan writes the change
// from the field the comparison hands it, so that field states the attribute:
// one that carries it in the type text alone declares no identity, and the plan
// drops the one the column has.
func TestCompare_HandsThePlanTheAttributesOfAType(t *testing.T) {
	tests := []struct {
		name       string
		dialect    string
		attributes string
		held       *catalog.Column
		want       schemamodel.Field
	}{
		{
			name: "an identity of the other kind", dialect: "postgres", attributes: `type="SERIAL" platform.postgres.type="BIGINT GENERATED ALWAYS AS IDENTITY"`,
			held: &catalog.Column{Name: "v", DataType: "bigint", IsNullable: "NO", IdentityGeneration: "BY DEFAULT"},
			want: schemamodel.Field{Type: "BIGINT", IdentityGeneration: "ALWAYS"},
		},
		{
			name: "an identity with options", dialect: "postgres",
			attributes: `type="SERIAL" platform.postgres.type="BIGINT GENERATED BY DEFAULT AS IDENTITY (START WITH 40)"`,
			held:       &catalog.Column{Name: "v", DataType: "bigint", IsNullable: "NO"},
			want:       schemamodel.Field{Type: "BIGINT", IdentityGeneration: "BY DEFAULT", IdentityOptions: "START WITH 40"},
		},
		{
			name: "another character set", dialect: "mysql", attributes: `type="TEXT" platform.mysql.type="VARCHAR(30) CHARACTER SET latin1"`,
			held: &catalog.Column{Name: "v", DataType: "varchar", ColumnType: "varchar(30)", CharacterMaxLength: new(30), IsNullable: "NO", EffectiveCollate: "ascii_general_ci"},
			want: schemamodel.Field{Type: "VARCHAR(30)", Collate: "latin1_swedish_ci"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			columns := overriddenFieldDiffs(c, test.dialect, test.attributes, test.held)

			c.Assert(columns, qt.HasLen, 1)
			desired := columns[0].Desired
			c.Assert(schemamodel.Field{
				Type: desired.Type, Collate: desired.Collate,
				IdentityGeneration: desired.IdentityGeneration, IdentityOptions: desired.IdentityOptions,
			}, qt.DeepEquals, test.want)
		})
	}
}
