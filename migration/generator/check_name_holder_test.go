package generator_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/feature/synonym"
)

// holderStatements lists the column changes of nodes as
// [columnChangeStatements] does, and each synonym statement as `<action>
// synonym <name>`, in plan order.
func holderStatements(nodes []ast.Node) []string {
	var statements []string
	for _, node := range nodes {
		statements = append(statements, columnChangeStatements([]ast.Node{node})...)
		if extension, ok := node.(*ast.ExtensionStatement); ok {
			if operation, ok := extension.Payload.(*synonym.Operation); ok {
				statements = append(statements, string(operation.Action)+" synonym "+operation.Synonym.Schema+"."+operation.Synonym.Name)
			}
		}
	}
	return statements
}

// synonymFixture is a synonym dbo.t_n_check for dbo.t.
func synonymFixture() synonym.Synonym {
	return synonym.Synonym{Schema: "dbo", Name: "t_n_check", Target: "dbo.t"}
}

// observedSynonyms is the database's synonym of each schema.name for dbo.t.
func observedSynonyms(names ...[2]string) []schemaext.Object {
	objects := make([]schemaext.Object, 0, len(names))
	for _, name := range names {
		objects = append(objects, synonym.ObservedObject(synonym.ObservedSynonym{Synonym: synonym.Synonym{Schema: name[0], Name: name[1], Target: "dbo.t"}}))
	}
	return objects
}

// TestSQLServerCheckBesideASynonymThePlanDrops_HappyPath changes the type of
// n under a CHECK the server named while the schema holds a synonym
// t_n_check, which a declaration that describes every synonym leaves out
// (zsyn4). SQL Server keeps the synonym in the namespace of the schema beside
// the constraints. The plan drops the synonym ahead of the column change, so
// the CHECK takes the plain name, and the rollback creates it again after
// its own column change has dropped t_n_check. Counted as a holder the plan
// keeps, the CHECK is t_n_check1 and the next plan renames it; dropped after
// the column change, the synonym still has the name when the CHECK is added,
// and the ADD fails with error 2714.
//
// Only that synonym moves: the plan drops s2.t_n_check, whose name the CHECK
// does not take in its own schema, and dbo.t_other with the other feature
// removals, after the column change.
func TestSQLServerCheckBesideASynonymThePlanDrops_HappyPath(t *testing.T) {
	c := qt.New(t)
	current := serverNamedCheck("n > 0", false)
	current.FeatureObjects = must.Must(schemaext.NewObjects(observedSynonyms([2]string{"dbo", "t_n_check"}, [2]string{"s2", "t_n_check"}, [2]string{"dbo", "t_other"})...))
	current.FeatureCoverage = must.Must(synonym.Coverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, nil))
	desired := widenedTable()
	desired.Fields[1].Check = "n > 0"
	desired.FeatureCoverage = must.Must(synonym.Coverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil))

	plan := planBothWays(c, platform.SQLServer, desired, current)

	c.Assert(holderStatements(plan.Forward.Nodes), qt.DeepEquals,
		[]string{"drop synonym dbo.t_n_check", "drop CK__t__n__4AB81AF0", "alter n", "add t_n_check", "drop synonym dbo.t_other", "drop synonym s2.t_n_check"},
	)
	c.Assert(holderStatements(plan.Reverse.Nodes), qt.DeepEquals,
		[]string{"drop t_n_check", "alter n", "add (unnamed)", "create synonym dbo.t_n_check", "create synonym dbo.t_other", "create synonym s2.t_n_check"},
	)
}

// TestSQLServerCheckBesideASynonymThePlanKeeps_HappyPath is the control: the
// declaration keeps the synonym, or does not describe synonyms and leaves it
// to the database, so the synonym holds its name past the plan and the CHECK
// is t_n_check1.
func TestSQLServerCheckBesideASynonymThePlanKeeps_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		objects  []schemaext.Object
		coverage schemaext.Coverage
	}{
		{
			name:     "a declared synonym",
			objects:  []schemaext.Object{synonym.DeclaredObject(synonym.DesiredSynonym{Synonym: synonymFixture()})},
			coverage: must.Must(synonym.Coverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil)),
		},
		{name: "a declaration that does not describe synonyms"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			current := serverNamedCheck("n > 0", false)
			current.FeatureObjects = must.Must(schemaext.NewObjects(synonym.ObservedObject(synonym.ObservedSynonym{Synonym: synonymFixture()})))
			current.FeatureCoverage = must.Must(synonym.Coverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, nil))
			desired := widenedTable()
			desired.Fields[1].Check = "n > 0"
			desired.FeatureObjects = must.Must(schemaext.NewObjects(test.objects...))
			desired.FeatureCoverage = test.coverage

			plan := planBothWays(c, platform.SQLServer, desired, current)

			c.Assert(holderStatements(plan.Forward.Nodes), qt.DeepEquals, []string{"drop CK__t__n__4AB81AF0", "alter n", "add t_n_check1"})
			c.Assert(holderStatements(plan.Reverse.Nodes), qt.DeepEquals, []string{"drop t_n_check1", "alter n", "add (unnamed)"})
		})
	}
}
