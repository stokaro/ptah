package tablelookup_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/tablelookup"
)

// TestResolveReference_HappyPath resolves a reference against the tables a
// document declares. A table declared without a schema sits in the dialect's
// default schema, so a reference that names that schema finds it, and a bare
// reference from such a table looks there first. Without the default schema a
// SQL Server file that declares u and references dbo.u is refused as naming
// an unknown table (stokaro/ptah#7404).
func TestResolveReference_HappyPath(t *testing.T) {
	u := schemamodel.Table{Name: "u"}
	dboU := schemamodel.Table{Schema: "dbo", Name: "u"}
	s2U := schemamodel.Table{Schema: "s2", Name: "u"}
	c := schemamodel.Table{Name: "c"}
	s2C := schemamodel.Table{Schema: "s2", Name: "c"}
	tests := []struct {
		name          string
		tables        []schemamodel.Table
		current       schemamodel.Table
		reference     string
		defaultSchema string
		want          string
	}{
		{
			name:          "the default schema names a table declared without one",
			tables:        []schemamodel.Table{u, c},
			current:       c,
			reference:     "dbo.u",
			defaultSchema: "dbo",
			want:          "u",
		},
		{
			name:          "from a table of another schema",
			tables:        []schemamodel.Table{u, s2C},
			current:       s2C,
			reference:     "dbo.u",
			defaultSchema: "dbo",
			want:          "u",
		},
		{
			name:          "a table declared in the default schema is preferred",
			tables:        []schemamodel.Table{dboU, c},
			current:       c,
			reference:     "dbo.u",
			defaultSchema: "dbo",
			want:          "dbo.u",
		},
		{
			name:          "a dialect without a default schema keeps the reference",
			tables:        []schemamodel.Table{u, c},
			current:       c,
			reference:     "dbo.u",
			defaultSchema: "",
			want:          "dbo.u",
		},
		{
			name:          "another schema keeps the reference",
			tables:        []schemamodel.Table{u, c},
			current:       c,
			reference:     "s2.u",
			defaultSchema: "dbo",
			want:          "s2.u",
		},
		{
			name:          "a bare reference from a table without a schema looks in the default schema",
			tables:        []schemamodel.Table{dboU, s2U, c},
			current:       c,
			reference:     "u",
			defaultSchema: "dbo",
			want:          "dbo.u",
		},
		{
			name:          "a bare reference two schemas hold stays ambiguous without a default schema",
			tables:        []schemamodel.Table{dboU, s2U, c},
			current:       c,
			reference:     "u",
			defaultSchema: "",
			want:          "u",
		},
		{
			name:          "a bare reference from a table of a schema finds that schema's table",
			tables:        []schemamodel.Table{dboU, s2U, s2C},
			current:       s2C,
			reference:     "u",
			defaultSchema: "dbo",
			want:          "s2.u",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := tablelookup.ResolveReference(test.tables, test.current, test.reference, test.defaultSchema)

			c.Assert(got, qt.Equals, test.want)
		})
	}
}
