package atlasschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
	"ptah.run/core/planext"
	"ptah.run/internal/schemacompare"
)

func TestApplyDiffPolicy_PreservesSameNamedIndexOnKeptTable(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{TablesRemoved: difftypes.TableRemovals{{Name: "users"}}}
	diff.SetIndexRemovals([]difftypes.IndexRef{
		{Name: "idx_shared", TableName: "users"},
		{Name: "idx_shared", TableName: "orders"},
	})

	got, _ := schemacompare.ApplyDiffPolicy(diff, skipping(planext.DropTable), "")

	c.Assert(got.IndexRemovals(), qt.DeepEquals, []difftypes.IndexRef{
		{Name: "idx_shared", TableName: "orders"},
	})
	c.Assert(diff.IndexRemovals(), qt.DeepEquals, []difftypes.IndexRef{
		{Name: "idx_shared", TableName: "orders"},
		{Name: "idx_shared", TableName: "users"},
	})
}
