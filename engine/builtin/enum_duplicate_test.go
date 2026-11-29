package builtin_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/core/yamlext"
	"ptah.run/core/yamlschema"
	"ptah.run/engine/builtin"
)

// TestValidateEnumDuplicates_HappyPath accepts values the server stores as
// distinct: 'ok' and 'ok ' are two labels of a PostgreSQL enum, and two
// values of a MySQL column of the binary character set, which keeps the
// trailing space.
func TestValidateEnumDuplicates_HappyPath(t *testing.T) {
	tests := []struct {
		name, dialect string
		database      *schemamodel.Database
	}{
		{
			name:    "a trailing space on PostgreSQL",
			dialect: platform.Postgres,
			database: enumColumnDatabase(schemamodel.Field{Type: "mood"},
				schemamodel.Enum{Name: "mood", Values: []string{"ok", "ok "}}),
		},
		{
			name:     "a trailing space in a binary column on MySQL",
			dialect:  platform.MySQL,
			database: enumColumnDatabase(schemamodel.Field{Type: "ENUM", Enum: []string{"ok", "ok "}, Facets: binaryCharset}),
		},
		{
			name:     "distinct values on MariaDB",
			dialect:  platform.MariaDB,
			database: enumColumnDatabase(schemamodel.Field{Type: "ENUM", Enum: []string{"ok", "no"}}),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := builtin.ValidateSchema(test.database, test.dialect)

			c.Assert(err, qt.IsNil)
		})
	}
}

// TestValidateEnumDuplicates_FailurePath refuses a value declared twice, as the
// server stores it, and names the declaration that holds it. Measured on MySQL
// 26.10 and MariaDB 12.3, ENUM('a','a ') answers Error 1291 "Column 'e' has
// duplicated value 'a' in ENUM", and so does SET('a','a ') in SET.
func TestValidateEnumDuplicates_FailurePath(t *testing.T) {
	tests := []struct {
		name, dialect string
		database      *schemamodel.Database
		want          string
	}{
		{
			name:    "a named enum on PostgreSQL",
			dialect: platform.Postgres,
			database: enumColumnDatabase(schemamodel.Field{Type: "mood"},
				schemamodel.Enum{Name: "mood", Values: []string{"sad", "happy", "sad"}}),
			want: `enum "mood" declares the value "sad" twice: declare each value once`,
		},
		{
			name:     "a trailing space on MySQL",
			dialect:  platform.MySQL,
			database: enumColumnDatabase(schemamodel.Field{Type: "ENUM", Enum: []string{"ok", "ok "}}),
			want: `column "n" of table "c" declares the ENUM values "ok" and "ok ", which mysql stores as one value: ` +
				`declare each value once`,
		},
		{
			name:     "the same value on MariaDB",
			dialect:  platform.MariaDB,
			database: enumColumnDatabase(schemamodel.Field{Type: "ENUM", Enum: []string{"ok", "ok"}}),
			want:     `column "n" of table "c" declares the ENUM value "ok" twice: declare each value once`,
		},
		{
			name:     "the type text of an HCL column",
			dialect:  platform.MySQL,
			database: enumColumnDatabase(schemamodel.Field{Type: `enum("a","b","a")`}),
			want:     `column "n" of table "c" declares the ENUM value "a" twice: declare each value once`,
		},
		{
			name:     "the members of a SET type",
			dialect:  platform.MariaDB,
			database: enumColumnDatabase(schemamodel.Field{Type: "SET('a','a ')"}),
			want: `column "n" of table "c" declares the SET members "a" and "a ", which mariadb stores as one value: ` +
				`declare each value once`,
		},
		{
			name:    "a declared enum a MySQL column takes",
			dialect: platform.MySQL,
			database: enumColumnDatabase(schemamodel.Field{Type: "mood"},
				schemamodel.Enum{Name: "mood", Values: []string{"ok ", "ok"}}),
			want: `column "n" of table "c" declares the ENUM values "ok " and "ok", which mysql stores as one value: ` +
				`declare each value once`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := builtin.ValidateSchema(test.database, test.dialect)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
			c.Assert(err, qt.ErrorMatches, test.want)
		})
	}
}

// A YAML column's enum key names the values on the column, on PostgreSQL too,
// where the reader builds an enum type for them, and a top-level enums entry
// names them on the enum.
func TestValidateEnumDuplicates_FailurePathReadsAYAMLDocument(t *testing.T) {
	tests := []struct {
		name, document, want string
	}{
		{
			name: "a column's enum key",
			document: `tables:
  t:
    columns:
      id: {type: INTEGER, primary: true}
      c: {enum: [sad, happy, sad]}
`,
			want: `column "c" of table "t" declares the ENUM value "sad" twice: declare each value once`,
		},
		{
			name: "an enums entry",
			document: `enums:
  mood:
    values: [sad, sad]
`,
			want: `enum "mood" declares the value "sad" twice: declare each value once`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			parsed, err := yamlschema.Parse(c.Context(), yamlext.None(), []byte(test.document))
			c.Assert(err, qt.IsNil)

			err = builtin.ValidateSchema(parsed, platform.Postgres)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
			c.Assert(err, qt.ErrorMatches, test.want)
		})
	}
}
