package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
)

// disabledCheckTable declares `t (id, n)` with the CHECK t_n_positive, which
// the declaration may disable.
func disabledCheckTable(disabled bool) *schemamodel.Database {
	database := validatedCheckTable(false)
	database.Constraints[0].Disabled = disabled
	return database
}

// liveDisabledCheckTable is the table with the CHECK as SQL Server reports
// it: disabled and untrusted, enabled and untrusted, or enabled and trusted.
func liveDisabledCheckTable(disabled, notTrusted bool) *catalog.Database {
	database := liveValidatedCheckTable(notTrusted)
	database.Constraints[0].Disabled = disabled
	return database
}

// TestCompare_DisabledConstraint_PlansTheState plans what makes the database
// hold the CHECK in the state the declaration gives it (stokaro/ptah#7359). A
// declaration that disables it plans the disable over an enabled CHECK,
// trusted or not, and one that holds it enabled plans the validation over a
// disabled or untrusted one. A CHECK the declaration adds disabled is
// disabled once it exists.
func TestCompare_DisabledConstraint_PlansTheState(t *testing.T) {
	disabledCheck := []difftypes.ConstraintValidation{{TableName: "t", Name: "t_n_positive"}}
	tests := []struct {
		name          string
		desired       *schemamodel.Database
		live          *catalog.Database
		wantDisabled  []difftypes.ConstraintValidation
		wantValidated []difftypes.ConstraintValidation
		wantAdded     int
	}{
		{
			name: "disabled declared, enabled and trusted held", desired: disabledCheckTable(true),
			live: liveDisabledCheckTable(false, false), wantDisabled: disabledCheck,
		},
		{
			name: "disabled declared, enabled and untrusted held", desired: disabledCheckTable(true),
			live: liveDisabledCheckTable(false, true), wantDisabled: disabledCheck,
		},
		{
			name: "enabled declared, disabled held", desired: disabledCheckTable(false),
			live:          liveDisabledCheckTable(true, true),
			wantValidated: []difftypes.ConstraintValidation{{TableName: "t", Name: "t_n_positive", HeldDisabled: true}},
		},
		{
			name: "disabled declared, absent", desired: disabledCheckTable(true),
			live: liveTableWithoutCheck(), wantDisabled: disabledCheck, wantAdded: 1,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff := compareForDialect(platform.SQLServer, test.desired, test.live)

			c.Assert(diff.ConstraintsDisabled, qt.DeepEquals, test.wantDisabled)
			c.Assert(diff.ConstraintsValidated, qt.DeepEquals, test.wantValidated)
			c.Assert(diff.ConstraintsAdded, qt.HasLen, test.wantAdded)
			c.Assert(diff.ConstraintsRemoved, qt.HasLen, 0)
		})
	}
}

// TestCompare_DisabledConstraint_NoChange pairs a declaration that disables
// the CHECK with one the database holds disabled, which the server reports
// untrusted too: neither a disable nor a validation is planned.
func TestCompare_DisabledConstraint_NoChange(t *testing.T) {
	c := qt.New(t)

	diff := compareForDialect(platform.SQLServer, disabledCheckTable(true), liveDisabledCheckTable(true, true))

	c.Assert(diff.HasChanges(), qt.IsFalse, qt.Commentf("%+v", diff))
}
