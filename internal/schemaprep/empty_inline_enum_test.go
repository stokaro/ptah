package schemaprep_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/descriptor"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemaprep"
)

// emptyEnumTable declares a column of an enum with values.
func emptyEnumTable(values ...string) *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Schema: "app", Name: "t"}},
		Fields: []schemamodel.Field{{StructName: "T", Name: "id", Type: "INTEGER", Primary: true}, {StructName: "T", Name: "state", Type: "status"}},
		Enums:  []schemamodel.Enum{{Name: "status", Values: values}},
	}
}

// A target that builds an enum column from its values has nothing to build it
// from. The refusal covers every engine without an enum type, a provider's form
// among them, and names the column and the enum.
func TestValidateColumnTypes_RefusesAnEmptyEnumWithNoTypeToKeepIt(t *testing.T) {
	tests := []struct {
		name, dialect string
		form          schemaprep.EnumForm
	}{
		{name: "mysql", dialect: "mysql"},
		{name: "mariadb", dialect: "mariadb"},
		{name: "clickhouse", dialect: "clickhouse"},
		{name: "sqlite", dialect: "sqlite"},
		{name: "sqlserver", dialect: "sqlserver"},
		{name: "oracle", dialect: "oracle"},
		{name: "a provider's column type", dialect: "acme", form: schemaprep.EnumForm{Style: descriptor.EnumColumnType}},
		{name: "a provider's CHECK", dialect: "acme", form: schemaprep.EnumForm{Style: descriptor.EnumCheck, CheckType: "TEXT"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := schemaprep.ValidateColumnTypesForForm(emptyEnumTable(), test.dialect, test.form)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, `.*column "state" of table "app.t" has the type of enum "status", which declares no values, and `+test.dialect+` has no enum type .*`)
			c.Assert(schemaprep.ValidateColumnTypesForForm(emptyEnumTable("a"), test.dialect, test.form), qt.IsNil)
		})
	}
}

// An engine with enum types keeps the empty one, and a platform override that
// gives the column another type leaves the enum out of it.
func TestValidateColumnTypes_KeepsAnEmptyEnumWhereATypeHoldsIt(t *testing.T) {
	for _, dialect := range []string{"postgres", "cockroachdb", "yugabytedb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(schemaprep.ValidateColumnTypes(emptyEnumTable(), dialect), qt.IsNil)
		})
	}
	t.Run("an override", func(t *testing.T) {
		c := qt.New(t)
		declared := emptyEnumTable()
		declared.Fields[1].Overrides = map[string]map[string]string{"mysql": {"type": "VARCHAR(20)"}}

		c.Assert(schemaprep.ValidateColumnTypes(declared, "mysql"), qt.IsNil)
	})
}
