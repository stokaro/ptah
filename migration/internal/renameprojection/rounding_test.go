package renameprojection_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/migration/internal/renameprojection"
)

func TestRefuseRoundedValues_FailurePath(t *testing.T) {
	c := qt.New(t)
	diff := amountConversion()
	for _, rename := range []difftypes.DeclaredRename{
		{From: "public.contacts", To: "public.customers"},
		{Table: "public.customers", From: "old_amount", To: "amount"},
	} {
		diff.Renames = []difftypes.DeclaredRename{rename}
		err := renameprojection.RefuseRoundedValues(diff, identifier.ForDialect(platform.Postgres))
		c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
		c.Assert(err.Error(), qt.Contains, `column "amount" of table "public.customers"`)
	}
}

func TestRefuseRoundedValues_HappyPath(t *testing.T) {
	c := qt.New(t)
	names := identifier.ForDialect(platform.Postgres)
	c.Assert(renameprojection.RefuseRoundedValues(nil, names), qt.IsNil)

	diff := amountConversion()
	diff.Renames = []difftypes.DeclaredRename{
		{From: "other.contacts", To: "other.customers"},
		{Table: "public.customers", From: "address", To: "email"},
	}
	c.Assert(renameprojection.RefuseRoundedValues(diff, names), qt.IsNil)

	diff.Renames = []difftypes.DeclaredRename{{From: "public.customers", To: "public.contacts"}}
	diff.RenamesAfterChanges = true
	c.Assert(renameprojection.RefuseRoundedValues(diff, names), qt.IsNil)
}

func amountConversion() *difftypes.SchemaDiff {
	return &difftypes.SchemaDiff{TablesModified: []difftypes.TableDiff{{
		TableName: "public.customers",
		ColumnsModified: []difftypes.ColumnDiff{{
			ColumnName: "amount",
			Rounding:   &difftypes.Rounding{HeldType: "numeric(8,2)", DeclaredType: "numeric(8,1)"},
		}},
	}}}
}
