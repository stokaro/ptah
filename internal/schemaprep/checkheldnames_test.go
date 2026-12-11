package schemaprep_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/mssql/mssqlschema"
	"ptah.run/feature/synonym"
	"ptah.run/internal/schemaprep"
)

// synonymObject is a declared synonym schema.name for dbo.u.
func synonymObject(schema, name string) schemaext.Object {
	value := &synonym.DesiredSynonym{Synonym: synonym.Synonym{Schema: schema, Name: name, Target: "dbo.u"}}
	return schemaext.Object{Ref: value.Ref(), Value: value}
}

// policyObject is a SQL Server security policy schema.name; an empty schema
// takes the default, marked as defaulted.
func policyObject(schema, name string) schemaext.Object {
	return schemaext.Object{Ref: mssqlschema.SecurityPolicyRef(schema, name), Value: &mssqlschema.DesiredSecurityPolicy{}}
}

// observedSynonymObject is a synonym schema.name for dbo.u a read found.
func observedSynonymObject(schema, name string) schemaext.Object {
	value := &synonym.ObservedSynonym{Synonym: synonym.Synonym{Schema: schema, Name: name, Target: "dbo.u"}}
	return schemaext.Object{Ref: value.Ref(), Value: value}
}

// observedPolicyObject is a security policy schema.name a read found, keyed
// under a connection whose default schema is defaultSchema: an empty schema
// takes that default, marked as defaulted.
func observedPolicyObject(defaultSchema, schema, name string) schemaext.Object {
	semantics := identifier.ForDialect(platform.SQLServer)
	semantics.DefaultSchema = defaultSchema
	return schemaext.Object{Ref: mssqlschema.SecurityPolicyRefWith(semantics, schema, name), Value: &mssqlschema.ObservedSecurityPolicy{}}
}

// liveNamesPairing is a database that holds no CHECK and holds names in the
// object namespace of each schema, as live objects the declaration leaves to
// it.
type liveNamesPairing struct{ names map[string][]string }

func (liveNamesPairing) Held(schemamodel.Table) []schemaprep.HeldCheck { return nil }

func (liveNamesPairing) Match(context.Context, schemamodel.Table, []string, []schemaprep.HeldCheck) ([][]bool, error) {
	return nil, nil
}

func (p liveNamesPairing) HeldNamesBesideChecks(schema string) []string { return p.names[schema] }

// A synonym and a security policy hold their names in the object namespace of
// their schema on SQL Server (schemaext.SchemaNameHolder), so a column CHECK
// and a derived table CHECK are numbered past them; one of another schema
// holds no name there, and the default schema is compared without case.
func TestAssignDefaultCheckNames_PassesOverFeatureObjectsOnSQLServer(t *testing.T) {
	for _, test := range []struct {
		name     string
		features []schemaext.Object
		// wantColumn and wantTable are the names of t.v's CHECK and of the
		// table CHECK the reader named t_v_check1.
		wantColumn, wantTable string
	}{
		{name: "a synonym", features: []schemaext.Object{synonymObject("", "t_v_check")}, wantColumn: "t_v_check2", wantTable: "t_v_check1"},
		{name: "a synonym of the default schema", features: []schemaext.Object{synonymObject("DBO", "t_v_check")}, wantColumn: "t_v_check2", wantTable: "t_v_check1"},
		{name: "a synonym of another schema", features: []schemaext.Object{synonymObject("s2", "t_v_check")}, wantColumn: "t_v_check", wantTable: "t_v_check1"},
		{name: "a security policy", features: []schemaext.Object{policyObject("", "t_v_check")}, wantColumn: "t_v_check2", wantTable: "t_v_check1"},
		{name: "a security policy of another schema", features: []schemaext.Object{policyObject("s2", "t_v_check")}, wantColumn: "t_v_check", wantTable: "t_v_check1"},
		{
			name:       "a synonym holding the table CHECK's name",
			features:   []schemaext.Object{synonymObject("", "t_v_check1")},
			wantColumn: "t_v_check", wantTable: "t_v_check2",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := checkNamingDatabase(schemamodel.Constraint{
				StructName: "T", Table: "t", Type: "CHECK", Name: "t_v_check1", NameDerived: true, CheckExpression: "v < 10",
			})
			objects, err := schemaext.NewObjects(test.features...)
			c.Assert(err, qt.IsNil)
			database.FeatureObjects = objects

			assigned := schemaprep.AssignDefaultCheckNames(database, platform.SQLServer)

			c.Assert(assigned.Fields[0].CheckName, qt.Equals, test.wantColumn)
			c.Assert(assigned.Constraints[0].Name, qt.Equals, test.wantTable)
		})
	}
}

// FeatureNamesBesideChecks answers the names the holders of schema take, in
// identity order, on a dialect that keeps constraints in the namespace of the
// schema; Oracle keeps them apart, so a synonym there holds no CHECK name.
func TestFeatureNamesBesideChecks_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name, schema, dialect string
		want                  []string
	}{
		{name: "the default schema on SQL Server", dialect: platform.SQLServer, want: []string{"b_policy", "a_synonym"}},
		{name: "another schema on SQL Server", schema: "s2", dialect: platform.SQLServer, want: []string{"c_synonym"}},
		{name: "Oracle", dialect: platform.Oracle},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			objects, err := schemaext.NewObjects(
				synonymObject("", "a_synonym"), synonymObject("s2", "c_synonym"), policyObject("", "b_policy"),
			)
			c.Assert(err, qt.IsNil)

			c.Assert(schemaprep.FeatureNamesBesideChecks(objects, test.schema, test.dialect), qt.DeepEquals, test.want)
		})
	}
}

// A comparison numbers the CHECKs it names past the names its database holds
// for objects the declaration leaves to it (schemaprep.HeldNamesBesideChecks):
// such an object keeps its name past the plan, and SQL Server refuses a CHECK
// of that name with error 2714. A table CHECK whose name the reader derived
// is renamed past one too.
func TestAssignConstraintNamesAgainst_PassesOverHeldNames(t *testing.T) {
	for _, test := range []struct {
		name                  string
		held                  map[string][]string
		wantColumn, wantTable string
	}{
		{name: "a name of the column CHECK", held: map[string][]string{"": {"t_v_check"}}, wantColumn: "t_v_check2", wantTable: "t_v_check1"},
		{name: "a name of the derived table CHECK", held: map[string][]string{"": {"T_V_CHECK1"}}, wantColumn: "t_v_check", wantTable: "t_v_check2"},
		{name: "a name of another schema", held: map[string][]string{"s2": {"t_v_check", "t_v_check1"}}, wantColumn: "t_v_check", wantTable: "t_v_check1"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := checkNamingDatabase(schemamodel.Constraint{
				StructName: "T", Table: "t", Type: "CHECK", Name: "t_v_check1", NameDerived: true, CheckExpression: "v < 10",
			})

			assigned, err := schemaprep.AssignConstraintNamesAgainst(context.Background(), database, platform.SQLServer, liveNamesPairing{names: test.held})

			c.Assert(err, qt.IsNil)
			c.Assert(assigned.Fields[0].CheckName, qt.Equals, test.wantColumn)
			c.Assert(assigned.Constraints[0].Name, qt.Equals, test.wantTable)
		})
	}
}

// AssignConstraintNamesBeside names the CHECKs as the comparison will, past
// the names the database's feature objects hold, so the names a comparison
// asks the server about include the ones it gives; a nil holder names them as
// AssignDefaultConstraintNames does. The input keeps its names. A policy in
// the default schema of a connection that names another one is in the schema
// of t, which takes that default too.
func TestAssignConstraintNamesBeside_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name     string
		features []schemaext.Object
		want     string
	}{
		{name: "a live security policy", features: []schemaext.Object{observedPolicyObject("dbo", "", "t_v_check")}, want: "t_v_check1"},
		{
			name:     "a live security policy in the default schema the connection names",
			features: []schemaext.Object{observedPolicyObject("app", "", "t_v_check")},
			want:     "t_v_check1",
		},
		{
			name:     "a live security policy of another schema",
			features: []schemaext.Object{observedPolicyObject("dbo", "s2", "t_v_check")},
			want:     "t_v_check",
		},
		{name: "a live synonym", features: []schemaext.Object{observedSynonymObject("", "t_v_check")}, want: "t_v_check1"},
		{name: "a live synonym of another schema", features: []schemaext.Object{observedSynonymObject("s2", "t_v_check")}, want: "t_v_check"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := checkNamingDatabase()
			objects, err := schemaext.NewObjects(test.features...)
			c.Assert(err, qt.IsNil)

			assigned := schemaprep.AssignConstraintNamesBeside(database, platform.SQLServer,
				schemaprep.HeldFeatureObjects{Objects: objects, Dialect: platform.SQLServer},
			)

			c.Assert(assigned.Fields[0].CheckName, qt.Equals, test.want)
			c.Assert(database.Fields[0].CheckName, qt.Equals, "")
		})
	}
}

func TestAssignConstraintNamesBeside_NilHolder(t *testing.T) {
	c := qt.New(t)

	assigned := schemaprep.AssignConstraintNamesBeside(checkNamingDatabase(), platform.SQLServer, nil)

	c.Assert(assigned.Fields[0].CheckName, qt.Equals, "t_v_check")
}

// synonymCoverage is a coverage of representation that claims state for
// every synonym, and that the read did not inspect each of uninspected.
func synonymCoverage(c *qt.C, representation schemaext.Representation, state schemaext.KnowledgeState, uninspected ...schemaext.Object) schemaext.Coverage {
	c.Helper()
	subjects := make([]schemaext.SubjectCoverage, 0, len(uninspected))
	for _, object := range uninspected {
		subjects = append(subjects, schemaext.SubjectCoverage{Kind: synonym.Kind, Subject: object.Ref,
			Knowledge: schemaext.Knowledge{State: schemaext.Uninspected, Reason: "the read could not describe it"}})
	}
	coverage, err := schemaext.NewCoverage(representation, []schemaext.KindCoverage{{
		Model:     schemaext.CodecIdentity{Owner: "ptah.run/synonym", Kind: synonym.Kind, Representation: representation, Version: 1, Definition: "fixture-definition"},
		Knowledge: schemaext.GlobalKnowledge(schemaext.Knowledge{State: state, Reason: "the fixture claims it"}),
	}}, subjects)
	c.Assert(err, qt.IsNil)
	return coverage
}

// TestHeldFeatureObjects_HappyPath names a CHECK nobody named on t.v beside a
// live synonym t_v_check that the declaration leaves out. Where the
// declaration describes every synonym and the read described this one, the
// plan drops the synonym ahead of the CHECK, so the synonym holds no name and
// the CHECK takes t_v_check. Where the declaration does not describe synonyms,
// or the read could not describe this one, the plan keeps it and the CHECK
// passes over its name.
func TestHeldFeatureObjects_HappyPath(t *testing.T) {
	live := observedSynonymObject("", "t_v_check")
	tests := []struct {
		name     string
		declared schemaext.KnowledgeState
		skipped  []schemaext.Object
		want     string
	}{
		{name: "a declaration that describes every synonym", declared: schemaext.Complete, want: "t_v_check"},
		{name: "a declaration that does not describe synonyms", declared: schemaext.Uninspected, want: "t_v_check1"},
		{
			name: "a synonym the read could not describe", declared: schemaext.Complete, skipped: []schemaext.Object{live},
			want: "t_v_check1",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			objects, err := schemaext.NewObjects(live)
			c.Assert(err, qt.IsNil)
			held := schemaprep.HeldFeatureObjects{
				Objects:  objects,
				Declared: synonymCoverage(c, schemaext.Desired, test.declared),
				Held:     synonymCoverage(c, schemaext.Observed, schemaext.Complete, test.skipped...),
				Dialect:  platform.SQLServer,
			}

			assigned := schemaprep.AssignConstraintNamesBeside(checkNamingDatabase(), platform.SQLServer, held)

			c.Assert(assigned.Fields[0].CheckName, qt.Equals, test.want)
		})
	}
}
