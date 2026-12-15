package generator_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
)

// TestSQLServerCheckBesideANameOutOfScope_HappyPath changes the type of n
// under a CHECK the server named while a selection hides an object that holds
// t_n_check in the object namespace of dbo: the CHECK of a table --exclude u
// hides (stokaro/ptah#7391), or a view, a table or a function --exclude
// t_n_check hides (stokaro/ptah#7415). The plan changes nothing the selection
// hides, so the object keeps its name and the CHECK takes t_n_check1. Under
// t_n_check, measured on SQL Server 2025, the ADD fails with error 2714. A name
// out of scope in another schema holds nothing beside the constraints of dbo.
func TestSQLServerCheckBesideANameOutOfScope_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		held catalog.ObjectName
		want string
	}{
		{name: "the CHECK of an excluded table", held: catalog.ObjectName{Schema: "dbo", Table: "u", Name: "t_n_check", Kind: "constraint"}, want: "t_n_check1"},
		{name: "an excluded view", held: catalog.ObjectName{Schema: "dbo", Name: "t_n_check", Kind: "view"}, want: "t_n_check1"},
		{name: "an excluded function", held: catalog.ObjectName{Name: "T_N_CHECK", Kind: "function"}, want: "t_n_check1"},
		{name: "control: another schema", held: catalog.ObjectName{Schema: "s2", Name: "t_n_check", Kind: "view"}, want: "t_n_check"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			current := serverNamedCheck("n > 0", false)
			current.NamesOutOfScope = []catalog.ObjectName{test.held}
			desired := widenedTable()
			desired.Fields[1].Check = "n > 0"

			plan := planBothWays(c, platform.SQLServer, desired, current)

			c.Assert(holderStatements(plan.Forward.Nodes), qt.DeepEquals, []string{"drop CK__t__n__4AB81AF0", "alter n", "add " + test.want})
			c.Assert(holderStatements(plan.Reverse.Nodes), qt.DeepEquals, []string{"drop " + test.want, "alter n", "add (unnamed)"})
		})
	}
}
