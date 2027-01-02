package dbschematogo_test

import (
	"reflect"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/feature/synonym"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/dbschematogo"
	"ptah.run/internal/unreadviews"
)

// TestConvert_CarriesSynonyms pins that a synonym a read found reaches the IR
// as a declaration of the same alias and target.
//
// `ptah schema inspect` described no synonym at all, in any format, while the
// reader found every one: the loss was in this conversion, between the read and
// the document, so nothing that renders from a hand-built schema could see it
// (stokaro/ptah#2001). The reader keeps the target in the spelling a
// declaration uses, so the conversion carries it unchanged.
func TestConvert_CarriesSynonyms(t *testing.T) {
	c := qt.New(t)
	observed := synonym.ObservedSynonym{Synonym: synonym.Synonym{Name: "s_linked", Schema: "dbo", Target: "srv..dbo.gauge"}}

	converted := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), &catalog.Database{
		FeatureObjects:  must.Must(schemaext.NewObjects(synonym.ObservedObject(observed))),
		FeatureCoverage: must.Must(synonym.Coverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, nil)),
	}, "sqlserver", builtintest.Runtime()))

	c.Assert(must.Must(converted.FeatureObjects.All()), qt.DeepEquals, []schemaext.Object{
		synonym.DesiredObject(synonym.DesiredSynonym{Synonym: observed.Synonym}),
	})
}

// TestConvert_DecidesEveryFamilyTheReadCanCarry is the guard the two families
// stokaro/ptah#2001 lost would have needed.
//
// A family added to [catalog.Database] joins this conversion only if
// somebody remembers, and forgetting is silent: the read finds the objects, the
// IR does not carry them, and `schema inspect` describes a database that is
// missing part of itself.
//
// So every slice field of the read's shape is either converted -- named in
// [convertedFamilies] with the IR field it becomes -- or exempt, with the
// reason written down. A new family belongs in one list or the other, and this
// fails until it is in one.
func TestConvert_DecidesEveryFamilyTheReadCanCarry(t *testing.T) {
	for _, field := range readSliceFields() {
		t.Run(field, func(t *testing.T) {
			c := qt.New(t)
			_, converted := convertedFamilies[field]
			_, exempt := unconvertedFamilies[field]

			c.Assert(converted, qt.Not(qt.Equals), exempt,
				qt.Commentf("%s is in neither list, or in both", field))
		})
	}
}

// TestConvert_NamesAnIRFieldThatExists keeps [convertedFamilies] honest: a
// mapping to a field the IR does not have would satisfy the guard above while
// naming nothing.
func TestConvert_NamesAnIRFieldThatExists(t *testing.T) {
	irType := reflect.TypeFor[schemamodel.Database]()
	for _, irField := range convertedFamilies {
		t.Run(irField, func(t *testing.T) {
			c := qt.New(t)
			_, found := irType.FieldByName(irField)
			c.Assert(found, qt.IsTrue)
		})
	}
}

// readSliceFields is every object family the read's shape carries, derived from
// the struct rather than listed here.
func readSliceFields() []string {
	databaseType := reflect.TypeFor[catalog.Database]()
	fields := make([]string, 0, databaseType.NumField())
	for field := range databaseType.Fields() {
		if field.Type.Kind() != reflect.Slice {
			continue
		}
		fields = append(fields, field.Name)
	}
	return fields
}

// convertedFamilies maps each read family to the IR field it becomes.
var convertedFamilies = map[string]string{
	"Schemas":          "Schemas",
	"Tables":           "Tables",
	"FullTextCatalogs": "FullTextCatalogs",
	"FullTextIndexes":  "FullTextIndexes",
	"DefinedTypes":     "DefinedTypes",
	"Dictionaries":     "Dictionaries",
	"Enums":            "Enums",
	"Indexes":          "Indexes",
	"Constraints":      "Constraints",
	"Functions":        "Functions",
	"Sequences":        "Sequences",
	"Views":            "Views",
	"MatViews":         "MaterializedViews",
	"Triggers":         "Triggers",
	"RLSPolicies":      "RLSPolicies",
	"Roles":            "Roles",
	"Grants":           "Grants",
}

// unconvertedFamilies are the read families that deliberately do not become
// declarations, with the reason each one does not.
var unconvertedFamilies = map[string]string{
	"ExtensionRequirements":     "the server's available versions guide extension planning and describe no installed object",
	"ReservedNames":             "operational storage occupies names but must not become a managed declaration",
	"ObjectOwners":              "ownership is read for diagnostics; no declaration carries it",
	"ObjectOwnersOutOfScope":    "owners whose role a selector took out of the read, which only a comparison and a plan read",
	"RoleMemberships":           "read for the role graph rather than as a declarable object",
	"WideAccess":                "read for the security analysis's reach rules rather than as a declarable object",
	"WideGrants":                "read to refuse a table revoke a wider grant keeps, rather than as a declarable object",
	"RolesOutOfScope":           "a report about what the read did not cover, not an object",
	"SchemasOutOfScope":         "a report about the schemas the read did not cover, not an object",
	"UnregisteredVirtualTables": "a report about SQLite virtual tables no module registered",
	"UnreadTables":              "tables the read found and does not describe, which no declaration names",
	"UnreadViews":               "views the read holds no definition of, which no schema can describe, so the conversion refuses them",
	"UnreadRoles":               "principals whose privileges the read did not read, which only the reach rules read",
	"UnmodeledObjects":          "objects of a kind Ptah does not model, which no declaration can name",
	"RemovalBlockers":           "objects outside the model that block a drop, which only a plan reads",
	"RoutineUses":               "the calls that keep a function from a drop, which only a plan reads; the caller converts with the owners' objects",
	"ColumnDependents":          "objects outside the model that block a column change, which only a plan reads",
	"ViewParts":                 "what exists on a view, which a plan that creates the view again reads; the indexes and triggers among it are families of their own",
	"CreationPrivileges":        "what default privileges give a new object, which only a plan reads; the default privileges themselves are feature objects",
	"RolesNotInherited":         "the roles the connection belongs to without their rights, which only a plan reads",
	"NamesOutOfScope":           "the names of objects a selector took out of the read, which only a comparison reads",
	"TablesOutOfScope":          "the names of tables a selector took out of the read, which only a comparison reads",
}

// TestConvert_RefusesAReadHoldingAnUnreadView_FailurePath refuses a read that
// holds a view it has no definition of, naming every such view. The schema
// would leave the view out, so a comparison reaching it would drop the view,
// and a checkpoint or generated model would lose it.
func TestConvert_RefusesAReadHoldingAnUnreadView_FailurePath(t *testing.T) {
	c := qt.New(t)

	converted, err := dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), &catalog.Database{
		Views: []catalog.View{{Schema: "dbo", Name: "vr", Body: "SELECT 1 AS one"}},
		UnreadViews: []catalog.UnreadView{
			{Schema: "dbo", Name: "ve", Reason: "it is created WITH ENCRYPTION"},
			{Schema: "dbo", Name: "vh", Reason: "the connection lacks VIEW DEFINITION on it"},
		},
	}, "sqlserver", builtintest.Runtime())

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `(?s).*the read holds no definition of 2 views: dbo\.ve: it is created WITH ENCRYPTION; `+
		`dbo\.vh: the connection lacks VIEW DEFINITION on it\..*`)
	c.Assert(converted, qt.IsNil)
}

// TestConvert_ConvertsAReportedRead_HappyPath converts the read a reporting
// consumer passed through unreadviews.Reported: the views the read holds a
// definition of are converted.
func TestConvert_ConvertsAReportedRead_HappyPath(t *testing.T) {
	c := qt.New(t)
	read := &catalog.Database{
		Views:       []catalog.View{{Schema: "dbo", Name: "vr", Body: "SELECT 1 AS one"}},
		UnreadViews: []catalog.UnreadView{{Schema: "dbo", Name: "ve", Reason: "it is created WITH ENCRYPTION"}},
	}

	converted, err := dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), unreadviews.Reported(nil, read), "sqlserver", builtintest.Runtime())

	c.Assert(err, qt.IsNil)
	c.Assert(converted.Views, qt.HasLen, 1)
}
