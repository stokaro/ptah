package mysql_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/planner"
)

// A temporal key checks that the periods of its rows do not overlap, and a
// temporal foreign key that the referenced rows cover a whole period. No engine
// this planner serves takes either over a range column, as a declaration states
// it. MariaDB takes WITHOUT OVERLAPS over a PERIOD of two columns, measured on
// 12.3, which no declaration states. An addition planned without the clause is an
// ordinary key, which answers other questions and holds rows the declaration
// refuses, so the plan is refused.
func TestPlan_TemporalAdditions_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		addition difftypes.ConstraintAdditionInfo
		want     string
	}{
		{name: "foreign key", want: `.*constraint "stay" declares a FOREIGN KEY with PERIOD, which requires target capability temporal_keys.*`,
			addition: difftypes.ConstraintAdditionInfo{
				Name: "stay", TableName: "bookings", Type: "FOREIGN KEY", Columns: []string{"room_id", "during"},
				ForeignTable: "rooms", ForeignColumns: []string{"id", "during"}, Period: true,
			}},
		{name: "unique", want: `.*constraint "stay" declares a UNIQUE with WITHOUT OVERLAPS, which requires target capability temporal_keys.*`,
			addition: difftypes.ConstraintAdditionInfo{
				Name: "stay", TableName: "bookings", Type: "UNIQUE", Columns: []string{"room_id", "during"}, WithoutOverlaps: true,
			}},
		{name: "primary key", want: `.* declares a PRIMARY KEY with WITHOUT OVERLAPS, which requires target capability temporal_keys.*`,
			addition: difftypes.ConstraintAdditionInfo{
				Name: "stay", TableName: "bookings", Type: "PRIMARY KEY", Columns: []string{"room_id", "during"}, WithoutOverlaps: true,
			}},
	}
	for _, dialect := range []string{platform.MySQL, platform.MariaDB, platform.SQLServer, platform.Oracle} {
		for _, test := range tests {
			t.Run(dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)

				_, err := planner.GenerateSchemaDiffSQLStatements(t.Context(), builtintest.Runtime(),
					&difftypes.SchemaDiff{ConstraintsAdded: difftypes.ConstraintAdditions{test.addition}}, dialect)

				c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
				c.Assert(err, qt.ErrorMatches, test.want)
			})
		}
	}
}
