package schemaprep_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/postgres/pgtable"
	"ptah.run/internal/schemaprep"
)

// TestRenameSchema_HappyPath renames the schema on every declaration and every
// reference a document can write, and leaves an object of another schema and a
// name written without a schema where they are. The document renamed from is
// not modified.
func TestRenameSchema_HappyPath(t *testing.T) {
	tests := []struct {
		name           string
		written, want  *schemamodel.Database
		control        *schemamodel.Database
		schema, target string
	}{
		{name: "every kind", written: spelledDatabase("b", "other"), control: spelledDatabase("b", "other"), schema: "b", target: "a", want: spelledDatabase("a", "other")},
		{name: "every reference to a table", written: spelledTable("b", "items"), control: spelledTable("b", "items"), schema: "b", target: "a", want: spelledTable("a", "items")},
		{name: "names written without a schema", written: spelledTable("", "items"), control: spelledTable("", "items"), schema: "b", target: "a", want: spelledTable("", "items")},
		{name: "a schema the document does not name", written: spelledDatabase("b", "other"), control: spelledDatabase("b", "other"), schema: "c", target: "a", want: spelledDatabase("b", "other")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := schemaprep.RenameSchema(test.written, test.schema, test.target)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, test.want)
			c.Assert(test.written, qt.DeepEquals, test.control)
		})
	}
}

// TestRenameSchema_NothingToRename returns the document itself where the two
// names are one, and nothing for none.
func TestRenameSchema_NothingToRename(t *testing.T) {
	c := qt.New(t)
	database := spelledDatabase("b", "other")

	same, sameErr := schemaprep.RenameSchema(database, "b", "b")
	none, noneErr := schemaprep.RenameSchema(nil, "b", "a")

	c.Assert(sameErr, qt.IsNil)
	c.Assert(same, qt.Equals, database)
	c.Assert(noneErr, qt.IsNil)
	c.Assert(none, qt.IsNil)
}

// TestRenameSchema_KeepsOneEntryForASchemaDeclaredAlready keeps the entry of
// the schema renamed to, with what it says, and drops the renamed one. Two
// entries of one name are refused as a duplicate.
func TestRenameSchema_KeepsOneEntryForASchemaDeclaredAlready(t *testing.T) {
	c := qt.New(t)
	database := &schemamodel.Database{Schemas: []schemamodel.Schema{{Name: "b", Comment: "stage"}, {Name: "a", Comment: "prod"}, {Name: "other"}}}

	got, err := schemaprep.RenameSchema(database, "b", "a")

	c.Assert(err, qt.IsNil)
	c.Assert(got.Schemas, qt.DeepEquals, []schemamodel.Schema{{Name: "a", Comment: "prod"}, {Name: "other"}})
}

// TestRenameSchema_RenamesTheParentOfAPartition names the parent of a partition
// in the schema renamed to, because its CREATE TABLE ... PARTITION OF names it.
func TestRenameSchema_RenamesTheParentOfAPartition(t *testing.T) {
	c := qt.New(t)
	member := func(schema string) schemaext.Facets {
		return must.Must(schemaext.NewFacets(&pgtable.DesiredPartitionMember{PartitionMember: pgtable.PartitionMember{
			ParentSchema: schema, Parent: "events", Bound: "FOR VALUES FROM (1) TO (2)",
		}}))
	}
	database := &schemamodel.Database{Tables: []schemamodel.Table{
		{Name: "events_1", Schema: "b", Facets: member("b")},
		{Name: "away_1", Schema: "b", Facets: member("other")},
		{Name: "bare_1", Schema: "b", Facets: member("")},
	}}

	renamed, err := schemaprep.RenameSchema(database, "b", "a")

	c.Assert(err, qt.IsNil)
	c.Assert(partitionParents(c, renamed.Tables), qt.DeepEquals, []string{"a.events", "other.events", ".events"})
	c.Assert(partitionParents(c, database.Tables), qt.DeepEquals, []string{"b.events", "other.events", ".events"})
}
