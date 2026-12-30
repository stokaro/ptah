package modelast_test

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ast"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/chdictionary"
	"ptah.run/internal/modelast"
)

// routedKind is one declared object kind, the AST node the converter must
// produce for it, and how many of that node a conversion of routingFixture must
// contain.
//
// Counting nodes rather than searching rendered SQL is deliberate: this package
// decides which objects exist, and the renderer decides what each one means for
// a concrete engine. A comparison over SQL would fail here for the renderer's
// reasons and hide this converter's own answer.
type routedKind struct {
	name  string
	want  int
	count func([]ast.Node) int
}

var routedKinds = []routedKind{
	{name: "sequence", want: 1, count: countNodes[*ast.CreateSequenceNode]},
	{name: "role", want: 1, count: countNodes[*ast.CreateRoleNode]},
	{name: "table", want: 1, count: countNodes[*ast.CreateTableNode]},
	{name: "function", want: 1, count: countNodes[*ast.CreateFunctionNode]},
	{name: "view", want: 1, count: countNodes[*ast.CreateViewNode]},
	{name: "materialized view", want: 1, count: countNodes[*ast.CreateMaterializedViewNode]},
	{name: "trigger", want: 1, count: countNodes[*ast.CreateTriggerNode]},
	{name: "rls enable", want: 1, count: countNodes[*ast.AlterTableEnableRLSNode]},
	{name: "policy", want: 1, count: countNodes[*ast.CreatePolicyNode]},
	{name: "grant", want: 1, count: countNodes[*ast.GrantPrivilegeNode]},
	{name: "revoked grant", want: 1, count: countNodes[*ast.RevokePrivilegeNode]},
}

func countNodes[T ast.Node](statements []ast.Node) int {
	found := 0
	for _, statement := range statements {
		if _, matches := statement.(T); matches {
			found++
		}
	}
	return found
}

// routingFixture declares one object of every common kind in routedKinds.
// Owner types, such as a domain, use the feature lowering contract, whose
// fixtures select a runtime.
//
// Enums are deliberately absent. Four engines model an enum on the column
// instead of as a standalone type, so the enum node count legitimately differs
// by dialect -- the object is still emitted, inside the column -- and that is the
// one modeling difference this comparison must not mistake for a drop.
func routingFixture() schemamodel.Database {
	start := int64(1000)
	return schemamodel.Database{
		Sequences: []schemamodel.Sequence{{Name: "seq_probe", AsType: "bigint", Start: &start}},
		Roles:     []schemamodel.Role{{Name: "role_probe", Login: true, Inherit: true}},
		Tables:    []schemamodel.Table{{StructName: "T", Name: "table_probe"}},
		Fields: []schemamodel.Field{
			{StructName: "T", Name: "id", Type: "BIGINT", Primary: true},
			{StructName: "T", Name: "touched", Type: "TIMESTAMP", Nullable: true},
		},
		Functions:         []schemamodel.Function{{Name: "func_probe", Returns: "integer", Language: "sql", Body: "SELECT 1;"}},
		Views:             []schemamodel.View{{StructName: "V", Name: "view_probe", Body: "SELECT id FROM table_probe"}},
		MaterializedViews: []schemamodel.MaterializedView{{StructName: "MV", Name: "matview_probe", Body: "SELECT id FROM table_probe"}},
		Triggers: []schemamodel.Trigger{{
			StructName: "TR", Name: "trigger_probe", Table: "table_probe",
			Timing: "AFTER", Event: "INSERT", ForEach: "ROW", Body: "SELECT 1",
		}},
		RLSEnabledTables: []schemamodel.RLSEnabledTable{{StructName: "S", Table: "table_probe"}},
		RLSPolicies: []schemamodel.RLSPolicy{{
			StructName: "S", Name: "policy_probe", Table: "table_probe",
			PolicyFor: "SELECT", ToRoles: "role_probe", UsingExpression: "true",
		}},
		Grants: []schemamodel.Grant{{
			StructName: "G", Role: "role_probe", Privileges: []string{"SELECT"}, OnTable: "table_probe",
		}},
		RevokedGrants: []schemamodel.Grant{{
			StructName: "RG", Role: "role_probe", Privileges: []string{"INSERT"}, OnTable: "table_probe",
		}},
	}
}

// deniedGrantsFixture denies a privilege on a whole table and on one column.
// It stays out of routingFixture, which every PostgreSQL-family render reads,
// because only SQL Server writes a DENY.
func deniedGrantsFixture() schemamodel.Database {
	return schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "table_probe"}},
		Fields: []schemamodel.Field{
			{StructName: "T", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "T", Name: "secret", Type: "TEXT"},
		},
		Roles: []schemamodel.Role{{StructName: "R", Name: "role_probe"}},
		Grants: []schemamodel.Grant{{
			StructName: "G", Role: "role_probe", Privileges: []string{"SELECT"}, OnTable: "table_probe",
		}},
		DeniedGrants: []schemamodel.Grant{
			{StructName: "DG", Role: "role_probe", Privileges: []string{"UPDATE"}, OnTable: "table_probe"},
			{StructName: "DC", Role: "role_probe", Privileges: []string{"SELECT"}, OnTable: "table_probe", Columns: []string{"secret"}},
		},
	}
}

// TestCollectDatabase_DeniesAroundTheGrants places a DENY on a whole table
// before the grants and a DENY on a column after them. SQL Server keeps a
// column grant written after a DENY on its table, and a GRANT on a whole table
// takes the denies on its columns, so this order keeps every row the schema
// declares.
func TestCollectDatabase_DeniesAroundTheGrants(t *testing.T) {
	c := qt.New(t)

	statements := must.Must(modelast.CollectDatabase(deniedGrantsFixture(), "sqlserver", modelast.Lowering{Context: context.Background()})).Statements

	c.Assert(privilegeOrder(statements), qt.DeepEquals, []string{"DENY UPDATE ON table_probe", "GRANT SELECT ON table_probe", "DENY SELECT (secret) ON table_probe"})
}

// privilegeOrder names each GRANT and DENY of statements, in order.
func privilegeOrder(statements []ast.Node) []string {
	var order []string
	for _, statement := range statements {
		switch node := statement.(type) {
		case *ast.GrantPrivilegeNode:
			order = append(order, "GRANT "+privilegeTarget(node.Privileges, node.Columns, node.ObjectName))
		case *ast.DenyPrivilegeNode:
			order = append(order, "DENY "+privilegeTarget(node.Privileges, node.Columns, node.ObjectName))
		}
	}
	return order
}

// privilegeTarget spells privileges on object, and on its columns where there are some.
func privilegeTarget(privileges, columns []string, object string) string {
	spelled := strings.Join(privileges, ", ")
	if len(columns) > 0 {
		spelled += " (" + strings.Join(columns, ", ") + ")"
	}
	return spelled + " ON " + object
}

// TestCollectDatabase_EveryDialectGetsEveryDeclaredObject is this converter's half
// of stokaro/ptah#929 item 5: whether an object is converted is not a question
// the dialect name answers.
//
// Gating emission by name lists -- emitsStandaloneSequences,
// reportsUnsupportedSchemaObjects, supportsStandaloneViewsAndTriggers -- deletes
// a kind not on the list for a target here, before any renderer can report it.
// Measured with `ptah schema render` over one fixture declaring a sequence, a
// domain, a role, a table, a view and a function: fifteen objects absent at exit
// 0 with no comment and no warning, across clickhouse, mysql, mariadb,
// sqlserver and sqlite. Adding one more name to one of those lists closes an
// instance and leaves the class.
//
// The assertion reports the missing (dialect, kind) pairs, so a regression names
// what disappeared where.
func TestCollectDatabase_EveryDialectGetsEveryDeclaredObject(t *testing.T) {
	c := qt.New(t)

	spellings := acceptedSpellings(c)
	c.Assert(len(spellings) > 0, qt.IsTrue, qt.Commentf("the spelling extractor is broken"))

	missing := missingRoutedObjects(spellings)

	c.Assert(missing, qt.HasLen, 0,
		qt.Commentf("%d declared objects never reach a renderer:\n%s",
			len(missing), strings.Join(missing, "\n")))
}

// missingRoutedObjects returns one line per (spelling, kind) pair whose node
// count differs from what the fixture declares.
func missingRoutedObjects(spellings []string) []string {
	var missing []string
	for _, spelling := range spellings {
		statements := must.Must(modelast.CollectDatabase(routingFixture(), spelling, modelast.Lowering{Context: context.Background()})).Statements
		for _, kind := range routedKinds {
			got := kind.count(statements)
			if got == kind.want {
				continue
			}
			missing = append(missing, fmt.Sprintf("%-14s %-18s want %d, got %d", spelling, kind.name, kind.want, got))
		}
	}
	return missing
}

func sqlServerRoutingFixture() schemamodel.Database {
	return schemamodel.Database{
		DefinedTypes:     []schemaext.SQLServerType{{Name: "alias", Base: "int"}},
		FullTextCatalogs: []schemaext.FullTextCatalog{{Name: "search"}},
		FullTextIndexes:  []schemaext.FullTextIndex{{Table: "docs", Columns: []string{"body"}, Key: "pk_docs", Catalog: "search"}},
	}
}

func dictionaryRoutingFixture() schemamodel.Database {
	const sql = "CREATE DICTIONARY names (id UInt64, name String) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 't')) LIFETIME(300) LAYOUT(HASHED())"
	return schemamodel.Database{Dictionaries: []schemaext.Dictionary{must.Must(chdictionary.Parse(sql))}}
}

func TestCollectDatabase_DialectRoutes(t *testing.T) {
	c := qt.New(t)
	lower := modelast.Lowering{Context: t.Context()}
	ms, err := modelast.CollectDatabase(sqlServerRoutingFixture(), "sqlserver", lower)
	c.Assert(err, qt.IsNil)
	c.Assert(ms.Statements, qt.HasLen, 3)
	c.Assert(ms.Statements[0], qt.Satisfies, func(n ast.Node) bool { _, ok := n.(*ast.CreateTypeNode); return ok })
	c.Assert(ms.Statements[1].(*ast.RawSQLNode).SQL, qt.Contains, "CREATE FULLTEXT CATALOG [search]")
	c.Assert(ms.Statements[2].(*ast.RawSQLNode).SQL, qt.Contains, "CREATE FULLTEXT INDEX ON [docs]")
	ch, err := modelast.CollectDatabase(dictionaryRoutingFixture(), "clickhouse", lower)
	c.Assert(err, qt.IsNil)
	c.Assert(ch.Statements, qt.HasLen, 1)
	c.Assert(ch.Statements[0].(*ast.RawSQLNode).SQL, qt.Contains, "CREATE DICTIONARY `names`")
	_, err = modelast.CollectDatabase(dictionaryRoutingFixture(), "sqlserver", lower)
	c.Assert(err, qt.ErrorMatches, ".*DICTIONARY.*")
	_, err = modelast.CollectDatabase(sqlServerRoutingFixture(), "clickhouse", lower)
	c.Assert(err, qt.ErrorMatches, ".*alias and table types.*")
}

// TestCollectDatabase_TheRoutingFixtureCoversEveryDeclaredCollection is the control
// for the test above.
//
// The grid is only as complete as the fixture. A kind the fixture does not
// declare is a kind the comparison cannot lose, so a gate reintroduced for it
// would pass unnoticed -- which is how the earlier per-instance fixes each left
// the class open. This reads the collections schemamodel.Database actually has and
// requires every one of them to be either declared by the fixture or named here
// with a reason, so a new object kind added to Database fails this test until
// someone decides which it is.
func TestCollectDatabase_TheRoutingFixtureCoversEveryDeclaredCollection(t *testing.T) {
	c := qt.New(t)

	// Collections that are not standalone declared objects, each with the
	// reason it is out of scope for the routing grid.
	notObjectCollections := []string{
		"Fields",         // columns, carried inside CREATE TABLE
		"Indexes",        // emitted, but by name-independent phases already covered elsewhere
		"Constraints",    // table-level, carried inside CREATE TABLE or ADD CONSTRAINT
		"EmbeddedFields", // expanded into Fields before conversion
		"EmbeddedSources",
		"Schemas",     // namespaces, appended unconditionally and always have been
		"Enums",       // four engines model an enum on the column; see routingFixture
		"ManagedData", // row data, not DDL
		"Dependencies",
		"FunctionDependencies",
		"ReferenceKeys", // selectors retain these declarations for validation only
		"SelfReferencingForeignKeys",
		"NotDescribed",
	}

	declared := declaredCollectionNames(routingFixture())
	// Feature placements have their own routing and refusal fixtures. Their
	// controls prove named children survive, source claims do not invent DDL,
	// and unhandled facets fail before a visitor can publish partial output.
	for _, feature := range []struct {
		field   string
		fixture schemamodel.Database
	}{
		{field: "FeatureObjects", fixture: loweringFeatureFixture("postgres")},
		{field: "FeatureCoverage", fixture: loweringFeatureFixture("postgres")},
		{field: "Facets", fixture: unloweredFacetsFixture()},
		{field: "DeniedGrants", fixture: deniedGrantsFixture()},
		{field: "DefinedTypes", fixture: sqlServerRoutingFixture()},
		{field: "FullTextCatalogs", fixture: sqlServerRoutingFixture()},
		{field: "FullTextIndexes", fixture: sqlServerRoutingFixture()},
		{field: "Dictionaries", fixture: dictionaryRoutingFixture()},
	} {
		c.Assert(declaredCollectionNames(feature.fixture), qt.Contains, feature.field)
		declared = append(declared, feature.field)
	}
	all := allCollectionNames()

	uncovered := slices.DeleteFunc(all, func(name string) bool {
		return slices.Contains(declared, name) || slices.Contains(notObjectCollections, name)
	})

	c.Assert(uncovered, qt.HasLen, 0,
		qt.Commentf("schemamodel.Database collections the routing fixture neither declares nor excuses: %s",
			strings.Join(uncovered, ", ")))

	// Control on the control: the reflection really found the collections. An
	// extractor returning nothing would make the filter above trivially empty.
	c.Assert(len(all) > len(notObjectCollections), qt.IsTrue,
		qt.Commentf("reflection found %d fields on schemamodel.Database", len(all)))
	c.Assert(declared, qt.Contains, "Sequences")
	c.Assert(declared, qt.Contains, "Grants")
	c.Assert(declared, qt.Contains, "FeatureObjects")
	c.Assert(declared, qt.Contains, "FeatureCoverage")
	c.Assert(declared, qt.Contains, "Facets")
}

// allCollectionNames lists every exported field of schemamodel.Database, read from
// the type rather than copied, so a new collection appears here the day it is
// added.
func allCollectionNames() []string {
	databaseType := reflect.TypeFor[schemamodel.Database]()
	names := make([]string, 0, databaseType.NumField())
	for field := range databaseType.Fields() {
		names = append(names, field.Name)
	}
	return names
}

// declaredCollectionNames lists the exported fields the routing fixture actually
// populates. A field left at its zero value declares no object, so naming it in
// routedKinds would assert nothing.
func declaredCollectionNames(database schemamodel.Database) []string {
	value := reflect.ValueOf(database)
	names := make([]string, 0, value.NumField())
	for i := range value.NumField() {
		if value.Field(i).IsZero() {
			continue
		}
		names = append(names, value.Type().Field(i).Name)
	}
	return names
}
