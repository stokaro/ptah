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

// keyTextDiff compares a table t whose index i a source declares as key with a
// database that holds the index with the key held.
func keyTextDiff(c *qt.C, key schemamodel.IndexPart, held catalog.IndexPart) *difftypes.SchemaDiff {
	c.Helper()
	return must.Must(schemadiff.CompareWithDialect(c.Context(),
		&schemamodel.Database{
			Tables: []schemamodel.Table{{StructName: "T", Name: "t"}},
			Fields: []schemamodel.Field{{StructName: "T", Name: "a", Type: "TEXT", Nullable: true}},
			Indexes: []schemamodel.Index{{
				StructName: "T", Name: "i", Fields: []string{key.Name + key.Expr}, Parts: []schemamodel.IndexPart{key},
				Unstated: schemamodel.UnstatedIndexClauses(),
			}},
		},
		&catalog.Database{
			Tables:  []catalog.Table{{Name: "t", Columns: []catalog.Column{{Name: "a", DataType: "text", IsNullable: "YES"}}}},
			Indexes: []catalog.Index{{Name: "i", TableName: "t", Method: "btree", Parts: []catalog.IndexPart{held}}},
		},
		platform.Postgres, must.Must(builtin.New()),
	))
}

// TestCompare_AnIndexKeyHeldAsText compares the text of a key, which an HCL
// `expr` holds, with the key a server reports: the text states the collation,
// and a column with no text states none and leaves the one the database has.
func TestCompare_AnIndexKeyHeldAsText(t *testing.T) {
	collated := catalog.IndexPart{Name: "a", Collation: "C"}
	for _, test := range []struct {
		name string
		key  schemamodel.IndexPart
		held catalog.IndexPart
	}{
		{name: "the same collation", key: schemamodel.IndexPart{Expr: `"a" COLLATE "C"`}, held: collated},
		{name: "a column with no collation", key: schemamodel.IndexPart{Name: "a"}, held: collated},
		{name: "a call", key: schemamodel.IndexPart{Expr: `(lower(a)) COLLATE "C"`}, held: catalog.IndexPart{Expr: "lower(a)", Collation: "C"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff := keyTextDiff(c, test.key, test.held)

			c.Assert(diff.HasChanges(), qt.IsFalse)
		})
	}
}

// TestCompare_AChangedIndexKeyHeldAsText builds the index again where the text
// names another collation, and adds the key it states.
func TestCompare_AChangedIndexKeyHeldAsText(t *testing.T) {
	c := qt.New(t)

	diff := keyTextDiff(c, schemamodel.IndexPart{Expr: `"a" COLLATE "POSIX"`}, catalog.IndexPart{Name: "a", Collation: "C"})

	c.Assert(diff.IndexesRemoved, qt.DeepEquals, []difftypes.IndexRef{{Name: "i", TableName: "t"}})
	c.Assert(diff.IndexesAdded, qt.HasLen, 1)
	c.Assert(diff.IndexesAdded[0].Index.Parts, qt.DeepEquals, []schemamodel.IndexPart{{Name: "a", Collation: "POSIX"}})
}

// TestCompareSchemas_AnIndexKeyHeldAsText compares an HCL document with a SQL
// file that declares the same index, in both directions.
func TestCompareSchemas_AnIndexKeyHeldAsText(t *testing.T) {
	schema := func(part schemamodel.IndexPart) *schemamodel.Database {
		return &schemamodel.Database{
			Tables:  []schemamodel.Table{{StructName: "T", Name: "t"}},
			Fields:  []schemamodel.Field{{StructName: "T", Name: "a", Type: "TEXT", Nullable: true}},
			Indexes: []schemamodel.Index{{StructName: "T", Name: "i", Fields: []string{"a"}, Parts: []schemamodel.IndexPart{part}}},
		}
	}
	text, clauses := schema(schemamodel.IndexPart{Expr: `"a" COLLATE "C"`}), schema(schemamodel.IndexPart{Name: "a", Collation: "C"})
	for _, test := range []struct {
		name             string
		desired, current *schemamodel.Database
	}{
		{name: "the document toward the file", desired: clauses, current: text},
		{name: "the file toward the document", desired: text, current: clauses},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff, err := schemadiff.CompareSchemas(t.Context(), test.desired, test.current, platform.Postgres, must.Must(builtin.New()))

			c.Assert(err, qt.IsNil)
			c.Assert(diff.HasChanges(), qt.IsFalse)
		})
	}
}
