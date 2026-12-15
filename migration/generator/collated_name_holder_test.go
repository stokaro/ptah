package generator_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/generator"
	"ptah.run/migration/schemadiff"
)

// planUnderClasses compares desired with current as SQL Server does under a
// collation that put names in classes, each class keyed by its smallest
// spelling, with every other name of names a class of its own, and plans
// both ways.
func planUnderClasses(c *qt.C, desired *schemamodel.Database, current *catalog.Database, names []string, classes [][]string) (*generator.BidirectionalSchemaPlan, error) {
	c.Helper()
	var resolved []identifier.ResolvedName
	for _, name := range names {
		resolved = append(resolved, identifier.ResolvedName{Name: name, Key: name})
	}
	for _, class := range classes {
		for _, name := range class {
			resolved = append(resolved, identifier.ResolvedName{Name: name, Key: slices.Min(class)})
		}
	}
	runtime := must.Must(builtin.New())
	caps := capability.ForDialect(platform.SQLServer)
	diff, err := schemadiff.CompareWithDatabaseInfo(c.Context(), desired, current, catalog.ServerInfo{
		Dialect: platform.SQLServer, Capabilities: caps,
		IdentifierSemantics: identifier.ForSQLServerCatalog("Latin1_General_CS_AS").WithResolvedNames(resolved),
	}, nil, runtime)
	c.Assert(err, qt.IsNil)
	return generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: desired, CurrentSchema: current, Dialect: platform.SQLServer, Capabilities: caps,
	})
}

// readSynonym declares u, a synonym s for dbo.u, and a view v that reads it.
func readSynonym() *schemamodel.Database {
	desired := synonymsOf(keyedDeclaration("u"), "s")
	desired.Views = []schemamodel.View{{Name: "v", Body: "SELECT id FROM dbo.s"}}
	return desired
}

// namesOfTheReadSynonym are the names a comparison of [readSynonym] with the
// tables u and S asks the server about, besides S and s.
var namesOfTheReadSynonym = []string{"S_pkey", "dbo", "id", "n", "u", "u_pkey", "v"}

// TestSQLServerSynonymAViewReadsBesideAnObjectOfAnotherName_HappyPath creates
// a synonym s that a new view v reads while the plan drops an object whose
// name the server keeps apart from s: a table S under a case-sensitive
// collation (cs1), or a sequence s of another schema. The synonym goes ahead
// of the view and nothing waits for the drop. Measured on SQL Server 2025, a
// database under Latin1_General_CS_AS holds a table S and a synonym s side by
// side, and the migration applies and rolls back; read as one name, the plan
// is refused with "no order creates synonym dbo.s before its reader".
func TestSQLServerSynonymAViewReadsBesideAnObjectOfAnotherName_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		held     *catalog.Database
		forward  []string
		rollback []string
	}{
		{
			name:     "cs1: a table S under a case-sensitive collation",
			held:     keyedTables("u", "S"),
			forward:  []string{"create synonym .s", "create view v", "drop table S"},
			rollback: []string{"create table S", "drop synonym .s", "drop view v"},
		},
		{
			name:     "a sequence s of another schema",
			held:     heldBesideU(nil, []catalog.Sequence{{Schema: "s2", Name: "s", DataType: "bigint", Start: new(int64(1))}}, nil),
			forward:  []string{"create synonym .s", "create view v", "drop sequence s2.s"},
			rollback: []string{"create sequence s2.s", "drop synonym .s", "drop view v"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			plan, err := planUnderClasses(c, readSynonym(), test.held, append(slices.Clone(namesOfTheReadSynonym), "S", "s", "s2"), nil)

			c.Assert(err, qt.IsNil)
			c.Assert(objectStatements(plan.Forward.Nodes), qt.DeepEquals, test.forward)
			c.Assert(objectStatements(plan.Reverse.Nodes), qt.DeepEquals, test.rollback)
		})
	}
}

// TestSQLServerForeignKeyOfAKeptCaseSensitiveTableReleasesItsName_HappyPath
// drops T while t releases the name s to a synonym that a new view reads.
// T and t occupy distinct names under a case-sensitive collation, so the
// foreign key of t needs an explicit drop before the synonym is created.
func TestSQLServerForeignKeyOfAKeptCaseSensitiveTableReleasesItsName_HappyPath(t *testing.T) {
	c := qt.New(t)
	current := heldForeignKeyS()
	current.Tables = append(current.Tables, keyedTables("T").Tables...)
	desired := synonymsOf(keyedDeclaration("u", "t"), "s")
	desired.Fields = append(desired.Fields, schemamodel.Field{StructName: "t", Name: "uid", Type: "int", Nullable: true})
	desired.Views = []schemamodel.View{{Name: "v", Body: "SELECT id FROM dbo.s"}}

	plan, err := planUnderClasses(c, desired, current, []string{"dbo", "S", "s", "T", "t", "u", "v", "id", "n", "uid", "T_pkey", "t_pkey", "u_pkey"}, nil)

	c.Assert(err, qt.IsNil)
	c.Assert(holderAndViewStatements(plan.Forward.Nodes), qt.DeepEquals, []string{"drop s", "create synonym .s", "create view v", "drop table T"})
}

// TestSQLServerSynonymAViewReadsTakingAName_FailurePath is the refusal of
// [TestSQLServerSynonymReadByAViewTakingTheNameOfATable_FailurePath] where the
// server reads the dropped object's name as s: a table S under a
// case-insensitive collation, which puts S and s in one class, and a sequence
// s of the same schema, which the plan drops after the views.
func TestSQLServerSynonymAViewReadsTakingAName_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		held    *catalog.Database
		names   []string
		classes [][]string
	}{
		{
			name:    "a table S under a case-insensitive collation",
			held:    keyedTables("u", "S"),
			names:   namesOfTheReadSynonym,
			classes: [][]string{{"S", "s"}},
		},
		{
			name:  "a sequence s of the same schema",
			held:  heldBesideU(nil, []catalog.Sequence{{Schema: "dbo", Name: "s", DataType: "bigint", Start: new(int64(1))}}, nil),
			names: append(slices.Clone(namesOfTheReadSynonym), "s"),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			plan, err := planUnderClasses(c, readSynonym(), test.held, test.names, test.classes)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
			c.Assert(err, qt.ErrorMatches, `(?s).*no order creates synonym dbo\.s before its reader; make the change in two steps.*`)
			c.Assert(plan, qt.IsNil)
		})
	}
}

// TestSQLServerSynonymAViewReadsTakingTheNameOfAView_HappyPath drops a view S
// and creates a synonym s that a new view v reads, under a case-insensitive
// collation that reads S and s as one name. The plan drops S ahead of the
// views, creates the synonym and then v; the rollback drops the synonym ahead
// of S, which takes its name back. Dropped with the other views, after v, S
// held the name until after v, and the plan was refused with "no order
// creates synonym dbo.s before its reader" (stokaro/ptah#7472). Under a
// case-sensitive collation the two names are apart and S keeps its place.
func TestSQLServerSynonymAViewReadsTakingTheNameOfAView_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		names    []string
		classes  [][]string
		forward  []string
		rollback []string
	}{
		{
			name:     "case-insensitive",
			names:    namesOfTheReadSynonym,
			classes:  [][]string{{"S", "s"}},
			forward:  []string{"drop view dbo.S", "create synonym .s", "create view v"},
			rollback: []string{"drop synonym .s", "create view dbo.S", "drop view v"},
		},
		{
			name:     "control: case-sensitive",
			names:    append(slices.Clone(namesOfTheReadSynonym), "S", "s"),
			forward:  []string{"create synonym .s", "create view v", "drop view dbo.S"},
			rollback: []string{"create view dbo.S", "drop synonym .s", "drop view v"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			held := keyedTables("u")
			held.Views = []catalog.View{{Name: "S", Schema: "dbo", Body: "SELECT id FROM dbo.u"}}

			plan, err := planUnderClasses(c, readSynonym(), held, test.names, test.classes)

			c.Assert(err, qt.IsNil)
			c.Assert(objectStatements(plan.Forward.Nodes), qt.DeepEquals, test.forward)
			c.Assert(objectStatements(plan.Reverse.Nodes), qt.DeepEquals, test.rollback)
		})
	}
}
