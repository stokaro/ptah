package generator_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/generator"
	"ptah.run/migration/schemadiff"
)

// statisticsOnS is statistics made with CREATE STATISTICS on t.s,
// statisticsFilteredOnS statistics whose WHERE reads t.s, viewOverS a view of
// dbo created WITH SCHEMABINDING that reads t.s, and functionOverS such a
// function, as the SQL Server reader records them.
var (
	statisticsOnS         = catalog.ColumnDependent{Table: "t", Kind: catalog.ColumnDependentStatistics, Name: "st_s", Columns: []string{"s"}}
	statisticsFilteredOnS = catalog.ColumnDependent{Table: "t", Kind: catalog.ColumnDependentStatisticsFilter, Name: "st_f", Columns: []string{"s"}}
	functionOverS         = catalog.ColumnDependent{Table: "t", Kind: catalog.ColumnDependentSchemaBoundFunction, Name: "dbo.f", Columns: []string{"s"}}
	viewOverS             = catalog.ColumnDependent{Table: "t", Kind: catalog.ColumnDependentSchemaBoundView, Name: "dbo.v", Columns: []string{"id", "s"}}
	statisticsOnID        = catalog.ColumnDependent{Table: "t", Kind: catalog.ColumnDependentStatistics, Name: "st_id", Columns: []string{"id"}}
	heldViewV             = catalog.View{Name: "v", Body: "SELECT id, s FROM dbo.t"}
)

// TestColumnChangeUnderAReadDependent_FailurePath refuses a change of t.s that
// SQL Server refuses while statistics or a schema-bound view reads the column,
// measured on SQL Server 2025: statistics refuse int to bigint and NULL to NOT
// NULL as an index does, and a schema-bound view refuses every change, a
// longer nvarchar too, as do a schema-bound function and the WHERE of filtered
// statistics. The refusal keeps the ALTER out of a plan while a blocking
// dependent will still exist when it runs.
func TestColumnChangeUnderAReadDependent_FailurePath(t *testing.T) {
	tests := []struct {
		name          string
		held          string
		declared      string
		notNull       bool
		dependent     catalog.ColumnDependent
		views         []catalog.View
		declaredViews []schemamodel.View
		want          string
	}{
		{
			name: "int to bigint under statistics", held: "INT", declared: "bigint", dependent: statisticsOnS,
			want: `.*column "s" of table "t" cannot change while statistics "st_s" depends on it: ` +
				`SQL Server refuses the ALTER COLUMN with error 5074; drop the statistics in a change of its own first`,
		},
		{
			name: "NULL to NOT NULL under statistics", held: "INT", declared: "int", notNull: true, dependent: statisticsOnS,
			want: `.*column "s" of table "t" cannot change while statistics "st_s" depends on it.*`,
		},
		{
			name: "longer nvarchar under a schema-bound view", held: "NVARCHAR(10)", declared: "nvarchar(20)", dependent: viewOverS,
			views: []catalog.View{heldViewV}, declaredViews: []schemamodel.View{{Name: "v", Body: heldViewV.Body}},
			want: `.*column "s" of table "t" cannot change while schema-bound view "dbo.v" depends on it: ` +
				`SQL Server refuses the ALTER COLUMN with error 5074; drop the schema-bound view in a change of its own first`,
		},
		{
			name: "longer nvarchar under the filter of statistics", held: "NVARCHAR(10)", declared: "nvarchar(20)",
			dependent: statisticsFilteredOnS,
			want: `.*column "s" of table "t" cannot change while filtered statistics "st_f" depends on it: ` +
				`SQL Server refuses the ALTER COLUMN with error 5074; drop the filtered statistics in a change of its own first`,
		},
		{
			name: "longer nvarchar under a schema-bound function", held: "NVARCHAR(10)", declared: "nvarchar(20)",
			dependent: functionOverS,
			want:      `.*column "s" of table "t" cannot change while schema-bound function "dbo.f" depends on it.*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired, current := columnSOfType(test.held, test.declared, "", nil, nil)
			desired.Fields[1].Nullable = !test.notNull
			current.ColumnDependents = []catalog.ColumnDependent{test.dependent}
			current.Views, desired.Views = test.views, test.declaredViews
			runtime := must.Must(builtin.New())
			caps := capability.ForDialect(platform.SQLServer)
			diff, err := schemadiff.CompareWithDatabaseInfo(c.Context(), desired, current,
				catalog.ServerInfo{Dialect: platform.SQLServer, Capabilities: caps}, nil, runtime)
			c.Assert(err, qt.IsNil)

			plan, err := generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
				Runtime: runtime, Diff: diff, DesiredSchema: desired, CurrentSchema: current, Dialect: platform.SQLServer, Capabilities: caps,
			})

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(plan, qt.IsNil)
		})
	}
}

func TestRemovedSQLServerSchemaBoundViewBracketsColumnChange_HappyPath(t *testing.T) {
	c := qt.New(t)
	desired, current := columnSOfType("NVARCHAR(10)", "nvarchar(20)", "", nil, nil)
	current.ColumnDependents = []catalog.ColumnDependent{viewOverS}
	current.Views = []catalog.View{
		{Name: "v", Body: heldViewV.Body, Attributes: []string{"SCHEMABINDING"}},
		{Name: "v2", Body: "SELECT id, s FROM dbo.v", Attributes: []string{"SCHEMABINDING"}},
	}

	plan := planBothWays(c, platform.SQLServer, desired, current)

	c.Assert(holderAndViewStatements(plan.Forward.Nodes), qt.DeepEquals, []string{"drop view v2", "drop view v", "alter s"})
	c.Assert(holderAndViewStatements(plan.Reverse.Nodes), qt.DeepEquals, []string{"alter s", "create view v", "create view v2"})
}

// TestColumnChangeUnderAReadDependent_HappyPath plans the changes SQL Server
// takes beside such a dependent, measured on SQL Server 2025: a longer
// nvarchar under statistics, and any change of a column the dependent does
// not read.
func TestColumnChangeUnderAReadDependent_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		held      string
		declared  string
		dependent catalog.ColumnDependent
	}{
		{name: "longer nvarchar under statistics", held: "NVARCHAR(10)", declared: "nvarchar(20)", dependent: statisticsOnS},
		{name: "int to bigint beside statistics on another column", held: "INT", declared: "bigint", dependent: statisticsOnID},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired, current := columnSOfType(test.held, test.declared, "", nil, nil)
			current.ColumnDependents = []catalog.ColumnDependent{test.dependent}

			plan := planBothWays(c, platform.SQLServer, desired, current)

			c.Assert(columnChangeStatements(plan.Forward.Nodes), qt.DeepEquals, []string{"alter s"})
		})
	}
}
