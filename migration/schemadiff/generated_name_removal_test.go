package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// TestCompare_GeneratedNameRemoval_HappyPath removes a CHECK the server named,
// which the declaration no longer holds. The removal says the name is the
// server's and carries the condition and the deferral as the read holds them,
// which is what finds the CHECK in another account, where the server gave it
// another name (stokaro/ptah#6764).
func TestCompare_GeneratedNameRemoval_HappyPath(t *testing.T) {
	c := qt.New(t)

	diff, err := schemadiff.CompareWithDatabaseInfo(t.Context(), declaredTable("things"),
		thingsHolding(catalog.Constraint{Name: "SYS_C008933", GeneratedName: true, CheckClause: new("id > 0"), Deferrable: true, Initially: "deferred"}),
		oracleRead(), nil, must.Must(builtin.New()))

	c.Assert(err, qt.IsNil)
	c.Assert(diff.ConstraintsRemoved, qt.DeepEquals, difftypes.ConstraintRemovals{{
		Name: "SYS_C008933", TableName: "APP.THINGS", Type: "CHECK", Columns: []string{"ID"},
		Identity:      difftypes.ConstraintIdentity{Schema: "app", Table: "things", Name: "sys_c008933"},
		GeneratedName: true, CheckExpression: "id > 0", Deferrable: true, Initially: "deferred",
	}})
}

// TestCompare_GeneratedNameRemoval_FailurePath removes a CHECK whose name the
// author chose. Its name finds it everywhere, so the removal carries neither
// the mark, the condition nor the deferral.
func TestCompare_GeneratedNameRemoval_FailurePath(t *testing.T) {
	c := qt.New(t)

	diff, err := schemadiff.CompareWithDatabaseInfo(t.Context(), declaredTable("things"),
		thingsHolding(catalog.Constraint{Name: "ID_POS", CheckClause: new("id > 0"), Deferrable: true, Initially: "deferred"}),
		oracleRead(), nil, must.Must(builtin.New()))

	c.Assert(err, qt.IsNil)
	c.Assert(diff.ConstraintsRemoved, qt.DeepEquals, difftypes.ConstraintRemovals{{
		Name: "ID_POS", TableName: "APP.THINGS", Type: "CHECK", Columns: []string{"ID"},
		Identity: difftypes.ConstraintIdentity{Schema: "app", Table: "things", Name: "id_pos"},
	}})
}
