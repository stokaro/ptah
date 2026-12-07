package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// sqlServerOptions compares as SQL Server at the default schema dbo.
func sqlServerOptions() *config.CompareOptions {
	semantics := identifier.ForDialect("sqlserver")
	semantics.DefaultSchema = "dbo"
	return &config.CompareOptions{Dialect: "sqlserver", IdentifierSemantics: &semantics}
}

// indexedViews declares the view dbo.v WITH SCHEMABINDING over declaredBody
// and the server holds it over heldBody, each with the unique clustered index
// v_a.
func indexedViews(declaredBody, heldBody string) (*schemamodel.Database, *catalog.Database) {
	return &schemamodel.Database{
		Views: []schemamodel.View{{Name: "dbo.v", Body: declaredBody, Attributes: []string{"SCHEMABINDING"}}},
		Indexes: []schemamodel.Index{{
			Name: "v_a", TableName: "dbo.v", Fields: []string{"a"}, Unique: true, Type: "CLUSTERED",
		}},
	}, &catalog.Database{
		Views: []catalog.View{{Schema: "dbo", Name: "v", Body: heldBody, Attributes: []string{"SCHEMABINDING"}}},
		Indexes: []catalog.Index{{
			Name: "v_a", TableName: "v", Schema: "dbo", Columns: []string{"a"}, IsUnique: true, Method: "CLUSTERED",
		}},
	}
}

// TestCompare_IndexOfAChangedView_HappyPath records an index the declaration
// and the catalog agree on, on a view whose query changes, as a removal and an
// addition. Measured on SQL Server 2025 (17.0.5065.9), CREATE OR ALTER VIEW
// leaves the view with no index, so a kept index is gone after the plan and
// nothing creates it again.
func TestCompare_IndexOfAChangedView_HappyPath(t *testing.T) {
	c := qt.New(t)
	desired, held := indexedViews("SELECT a, b, a + b AS c FROM dbo.t", "SELECT a, b FROM dbo.t")

	diff, err := schemadiff.CompareWithOptions(t.Context(), desired, held, sqlServerOptions(), must.Must(builtin.New()))

	c.Assert(err, qt.IsNil)
	c.Assert(diff.ViewsModified, qt.HasLen, 1)
	c.Assert(diff.IndexAdditions(), qt.DeepEquals, []difftypes.IndexRef{{Name: "v_a", TableName: "dbo.v"}})
	c.Assert(diff.IndexRemovals(), qt.DeepEquals, []difftypes.IndexRef{{Name: "v_a", TableName: "dbo.v"}})
}

// TestCompare_IndexOfAnUnchangedView_HappyPath is the control: a view whose
// query stays keeps its index, and the comparison finds nothing to do.
func TestCompare_IndexOfAnUnchangedView_HappyPath(t *testing.T) {
	c := qt.New(t)
	desired, held := indexedViews("SELECT a, b FROM dbo.t", "SELECT a, b FROM dbo.t")

	diff, err := schemadiff.CompareWithOptions(t.Context(), desired, held, sqlServerOptions(), must.Must(builtin.New()))

	c.Assert(err, qt.IsNil)
	c.Assert(diff.HasChanges(), qt.IsFalse)
	c.Assert(diff.Matched.Indexes, qt.Equals, 1)
}
