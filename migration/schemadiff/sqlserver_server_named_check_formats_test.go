package schemadiff_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/annotation"
	"ptah.run/core/goschema"
	"ptah.run/core/schemamodel"
	"ptah.run/core/yamlext"
	"ptah.run/core/yamlschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/dbmlparse"
	"ptah.run/migration/schemadiff"
)

// parseHCL reads source as an Atlas HCL schema file.
func parseHCL(source string) (*schemamodel.Database, error) {
	return atlashcl.Parse(context.Background(), []byte(source), "schema.hcl")
}

// parseDBML reads source as a DBML schema file.
func parseDBML(source string) (*schemamodel.Database, error) {
	return dbmlparse.Parse(source, dbmlparse.Options{File: "schema.dbml"})
}

// parseYAML reads source as a YAML schema file.
func parseYAML(source string) (*schemamodel.Database, error) {
	return yamlschema.Parse(context.Background(), yamlext.None(), []byte(source))
}

// parseGo reads source as a Go file of annotated entities.
func parseGo(source string) (*schemamodel.Database, error) {
	database, err := goschema.ParseSource(annotation.None(), "entities.go", source)
	return &database, err
}

// itemsServerNamedCheck is the read of dbo.items holding the CHECK SQL Server
// named CK__items__n__4CA06362, as the server prints its condition.
func itemsServerNamedCheck() *catalog.Database {
	return itemsHolding(catalog.Constraint{Name: "CK__items__n__4CA06362", GeneratedName: true, CheckClause: new("([n]>(0))")})
}

// TestCompareWithDatabase_SQLServerServerNamedCheckFormats_HappyPath compares a
// CHECK a schema file leaves unnamed, in each format that can, with the CHECK
// SQL Server named itself. A description of the database writes the CHECK that
// way: a check block with no label in HCL, an entry with no name in DBML. The
// reader names it after its table, as it names an entry of a checks list in
// HCL, YAML and a Go entity, and the name is Ptah's, so the two are one CHECK
// and nothing is planned. Taken as written, the name renames the server's
// CHECK, and the description plans sp_rename against the database it came from.
func TestCompareWithDatabase_SQLServerServerNamedCheckFormats_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		parse  func(string) (*schemamodel.Database, error)
		source string
	}{
		{
			name:   "an HCL check block with no label",
			parse:  parseHCL,
			source: "table \"items\" {\n  schema = schema.dbo\n  column \"id\" {\n    type = int\n  }\n  column \"n\" {\n    type = int\n    null = true\n  }\n  primary_key {\n    columns = [column.id]\n  }\n  check {\n    expr = \"([n]>(0))\"\n  }\n}\nschema \"dbo\" {}\n",
		},
		{
			name:   "an HCL checks list",
			parse:  parseHCL,
			source: "table \"items\" {\n  schema = schema.dbo\n  column \"id\" {\n    type = int\n  }\n  column \"n\" {\n    type = int\n    null = true\n  }\n  primary_key {\n    columns = [column.id]\n  }\n  checks = [\"([n]>(0))\"]\n}\nschema \"dbo\" {}\n",
		},
		{
			name:   "a DBML check with no name",
			parse:  parseDBML,
			source: "Table dbo.items {\n  id int [pk]\n  n int [null]\n  Checks {\n    `([n]>(0))`\n  }\n}\n",
		},
		{
			name:   "a YAML checks list",
			parse:  parseYAML,
			source: "tables:\n  items:\n    schema: dbo\n    primary_key: [id]\n    checks: [\"([n]>(0))\"]\n    columns:\n      id: {type: INT}\n      n: {type: INT, nullable: true}\n",
		},
		{
			name:   "a Go entity's checks list",
			parse:  parseGo,
			source: "package entities\n\n//ptah:schema:table name=\"items\" schema=\"dbo\" checks=\"([n]>(0))\"\ntype Item struct {\n\t//ptah:schema:field name=\"id\" type=\"INT\" primary\n\tID int\n\t//ptah:schema:field name=\"n\" type=\"INT\"\n\tN *int\n}\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired, err := test.parse(test.source)
			c.Assert(err, qt.IsNil)

			diff, err := schemadiff.CompareWithDatabase(t.Context(), caseInsensitiveDatabase, desired, itemsServerNamedCheck(), nil, must.Must(builtin.New()))

			c.Assert(err, qt.IsNil)
			c.Assert(diff.ConstraintsAdded, qt.HasLen, 0)
			c.Assert(diff.ConstraintsRemoved, qt.HasLen, 0)
		})
	}
}

// TestCompareWithDatabase_SQLServerServerNamedCheckFormatsRenamed_HappyPath is
// the control: a CHECK a schema file names, in each format, renames the CHECK
// SQL Server named itself to that name, items_n_check included.
func TestCompareWithDatabase_SQLServerServerNamedCheckFormatsRenamed_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		parse  func(string) (*schemamodel.Database, error)
		source string
	}{
		{
			name:   "an HCL check block labeled items_n_check",
			parse:  parseHCL,
			source: "table \"items\" {\n  schema = schema.dbo\n  column \"id\" {\n    type = int\n  }\n  column \"n\" {\n    type = int\n    null = true\n  }\n  primary_key {\n    columns = [column.id]\n  }\n  check \"items_n_check\" {\n    expr = \"([n]>(0))\"\n  }\n}\nschema \"dbo\" {}\n",
		},
		{
			name:   "a DBML check named items_n_check",
			parse:  parseDBML,
			source: "Table dbo.items {\n  id int [pk]\n  n int [null]\n  Checks {\n    `([n]>(0))` [name: 'items_n_check']\n  }\n}\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired, err := test.parse(test.source)
			c.Assert(err, qt.IsNil)

			diff, err := schemadiff.CompareWithDatabase(t.Context(), caseInsensitiveDatabase, desired, itemsServerNamedCheck(), nil, must.Must(builtin.New()))

			c.Assert(err, qt.IsNil)
			c.Assert(diff.ConstraintsAdded.Names(), qt.DeepEquals, []string{"items_n_check"})
			c.Assert(diff.ConstraintsAdded[0].RenamedFrom, qt.Equals, "CK__items__n__4CA06362")
			c.Assert(diff.ConstraintsRemoved.Names(), qt.DeepEquals, []string{"CK__items__n__4CA06362"})
		})
	}
}
