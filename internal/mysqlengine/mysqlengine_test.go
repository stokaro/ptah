package mysqlengine_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemapreparation"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/internal/mysqlengine"
)

// The server reports an engine by one name, whatever case and whichever of its
// names the table was created with.
func TestSame(t *testing.T) {
	tests := []struct {
		name, left, right string
		want              bool
	}{
		{name: "one name in two cases", left: "innodb", right: "InnoDB", want: true},
		{name: "HEAP", left: "HEAP", right: "MEMORY", want: true},
		{name: "INNOBASE", left: "InnoDB", right: "innobase", want: true},
		{name: "MERGE", left: "MERGE", right: "MRG_MYISAM", want: true},
		{name: "MARIA", left: "Aria", right: "MARIA", want: true},
		{name: "two engines", left: "MyISAM", right: "InnoDB", want: false},
		{name: "an alias of another engine", left: "HEAP", right: "InnoDB", want: false},
		{name: "no engine read", left: "", right: "InnoDB", want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(mysqlengine.Same(test.left, test.right), qt.Equals, test.want)
		})
	}
}

// options are the facets of a table whose MySQL options are value, bound to
// targets where any are named.
func options(value mysqlschema.DesiredTable, targets ...string) schemaext.Facets {
	return must.Must(must.Must(schemaext.NewFacets(&value)).WithTargetScope(mysqlschema.TableKind, targets...))
}

// lower runs the lowering over one table on target.
func lower(ctx context.Context, target string, table schemamodel.Table) (desired, lowered *schemamodel.Database, err error) {
	desired = &schemamodel.Database{Tables: []schemamodel.Table{{Name: "other"}, table}}
	lowered, err = mysqlengine.Lowering{}.LowerDesired(ctx, schemapreparation.LoweringRequest{Target: target, Desired: desired})
	return desired, lowered, err
}

// The common engine joins the options the comparison reads, beside what they
// state, and the declaration that was handed in stays as it was.
func TestLowerDesired_TakesTheCommonEngine(t *testing.T) {
	tests := []struct {
		name, target string
		table        schemamodel.Table
		want         mysqlschema.DesiredTable
		wantScope    []string
	}{
		{name: "no options on MySQL", target: "mysql", table: schemamodel.Table{Name: "t", Engine: "MyISAM"},
			want: mysqlschema.DesiredTable{Engine: "MyISAM"}, wantScope: []string{"mysql"}},
		{name: "no options on MariaDB", target: "mariadb", table: schemamodel.Table{Name: "t", Engine: "Aria"},
			want: mysqlschema.DesiredTable{Engine: "Aria"}, wantScope: []string{"mariadb"}},
		{name: "options that name no engine", target: "mysql",
			table: schemamodel.Table{Name: "t", Engine: "MyISAM", Facets: options(mysqlschema.DesiredTable{Charset: "latin1", AutoIncrement: "7"}, "mariadb", "mysql")},
			want:  mysqlschema.DesiredTable{Engine: "MyISAM", Charset: "latin1", AutoIncrement: "7"}, wantScope: []string{"mariadb", "mysql"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			before := test.table.Facets

			desired, lowered, err := lower(t.Context(), test.target, test.table)

			c.Assert(err, qt.IsNil)
			got, found, err := schemaext.FacetAs[*mysqlschema.DesiredTable](lowered.Tables[1].Facets, mysqlschema.TableKind)
			c.Assert(err, qt.IsNil)
			c.Assert(found, qt.IsTrue)
			c.Assert(*got, qt.Equals, test.want)
			c.Assert(lowered.Tables[1].Facets.TargetScope(mysqlschema.TableKind), qt.DeepEquals, test.wantScope)
			c.Assert(lowered.Tables[1].Engine, qt.Equals, test.table.Engine)
			c.Assert(lowered.Tables[0], qt.DeepEquals, schemamodel.Table{Name: "other"})
			c.Assert(desired.Tables[1].Facets.Equal(before), qt.IsTrue)
		})
	}
}

// A table with nothing to lower leaves the schema as it is, the same value.
func TestLowerDesired_LeavesTheRest(t *testing.T) {
	tests := []struct {
		name  string
		table schemamodel.Table
	}{
		{name: "no engine", table: schemamodel.Table{Name: "t"}},
		{name: "an engine among the options alone", table: schemamodel.Table{Name: "t", Facets: options(mysqlschema.DesiredTable{Engine: "MyISAM"})}},
		{name: "an engine the options state instead",
			table: schemamodel.Table{Name: "t", Engine: "MyISAM", Facets: options(mysqlschema.DesiredTable{Engine: "InnoDB"})}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			desired, lowered, err := lower(t.Context(), "mysql", test.table)

			c.Assert(err, qt.IsNil)
			c.Assert(lowered, qt.Equals, desired)
		})
	}
}

func TestLowerDesired_FailurePath(t *testing.T) {
	t.Run("an engine that is no name", func(t *testing.T) {
		c := qt.New(t)
		_, lowered, err := lower(t.Context(), "mysql", schemamodel.Table{Name: "t", Engine: "ReplacingMergeTree(v)"})
		c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
		c.Assert(err, qt.ErrorMatches, `table "t": .*engine "ReplacingMergeTree\(v\)" is not a name.*`)
		c.Assert(lowered, qt.IsNil)
	})
	t.Run("another target", func(t *testing.T) {
		c := qt.New(t)
		_, lowered, err := lower(t.Context(), "postgres", schemamodel.Table{Name: "t", Engine: "InnoDB"})
		c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedDialect)
		c.Assert(lowered, qt.IsNil)
	})
	t.Run("a canceled context", func(t *testing.T) {
		c := qt.New(t)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, lowered, err := lower(ctx, "mysql", schemamodel.Table{Name: "t", Engine: "InnoDB"})
		c.Assert(err, qt.ErrorIs, context.Canceled)
		c.Assert(lowered, qt.IsNil)
	})
}
