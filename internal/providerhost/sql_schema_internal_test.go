package providerhost

// White-box testing required: the mapping from a provider's SQL schema reading
// to the host model is private to the adapter, and a unit test cannot start a
// provider process. The field audit must see every collection of a reading
// reach the model without one.

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"google.golang.org/protobuf/proto"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/sqlext"
	"ptah.run/internal/providerdiagnostic"
	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// sqlSchemaFieldHomes is the field audit ADR 0027 asks for: every field of
// schemamodel.Database, and where a provider's SQL schema reading puts it. A
// field a reading's common objects fill names its collection in SQLSchema. The
// others say what fills them instead, or why nothing does: the provider
// reports a construct with no home as UNSUPPORTED and names it.
var sqlSchemaFieldHomes = map[string]struct {
	home   string
	common bool
}{
	"Schemas":                    {"namespaces", true},
	"Tables":                     {"tables", true},
	"Fields":                     {"tables.columns", true},
	"Indexes":                    {"tables.indexes", true},
	"Constraints":                {"tables.constraints", true},
	"Enums":                      {"enums and tables.enums", true},
	"Sequences":                  {"sequences", true},
	"Views":                      {"views", true},
	"MaterializedViews":          {"views with materialized set", true},
	"Triggers":                   {"tables.triggers", true},
	"Roles":                      {"roles", true},
	"Grants":                     {"grants", true},
	"RevokedGrants":              {"grants with revoked set", true},
	"FullTextCatalogs":           {"refused: the common provider schema cannot declare SQL Server full-text catalogs", false},
	"FullTextIndexes":            {"refused: SQL Server full-text indexes require a catalog and a unique key outside the common provider index", false},
	"DefinedTypes":               {"refused: the provider reports UNSUPPORTED for SQL Server alias and table types", false},
	"Dictionaries":               {"refused: the provider reports UNSUPPORTED for ClickHouse dictionaries", false},
	"DeniedGrants":               {"none: only SQL Server has a DENY, and no provider engine reads one", false},
	"FeatureObjects":             {"native_objects, normalized by the provider", false},
	"FeatureCoverage":            {"coverage, the claim of the same reading", false},
	"NotDescribed":               {"filled by the reader from each document's header, not by the reply", false},
	"Dependencies":               {"derived from the tables by schemamodel.Finalize", false},
	"SelfReferencingForeignKeys": {"derived from the tables by schemamodel.Finalize", false},
	"ReferenceKeys":              {"selectors retain the original keys after the reader returns the complete schema", false},
	"FunctionDependencies":       {"derived by schemamodel.Finalize; functions have no home", false},
	"Functions":                  {"refused: the provider reports UNSUPPORTED", false},
	"RLSPolicies":                {"refused: the provider reports UNSUPPORTED", false},
	"RLSEnabledTables":           {"refused: the provider reports UNSUPPORTED", false},
	"ManagedData":                {"refused: the provider reports UNSUPPORTED", false},
	"EmbeddedFields":             {"refused: Go struct embedding has no SQL spelling", false},
	"EmbeddedSources":            {"refused: Go struct embedding has no SQL spelling", false},
	"Facets":                     {"refused: a database setting is a native object of the provider", false},
}

// fullSQLSchemaReply fills every collection of SQLSchema whose common objects
// the host maps.
func fullSQLSchemaReply() *protocol.SQLSchema {
	return &protocol.SQLSchema{
		Complete: true,
		Tables: []*protocol.DeclaredTable{{
			Name: "items", Schema: "app", PrimaryKey: []string{"id"}, PrimaryKeyParts: []*protocol.DeclaredKeyPart{{Column: "id", Descending: true}},
			Columns:     []*protocol.DeclaredColumn{{Name: "id", Type: "Int64"}, {Name: "state", Type: "state", EnumValues: []string{"on", "off"}, Nullable: true}},
			Enums:       []*protocol.DeclaredEnum{{Name: "state", Schema: "app", Values: []string{"on", "off"}}},
			Constraints: []*protocol.DeclaredConstraint{{Name: "positive", Type: "CHECK", CheckExpression: "id > 0"}},
			Indexes:     []*protocol.DeclaredIndex{{Name: "by_state", Fields: []string{"state"}, Parts: []*protocol.CapturedIndexPart{{Column: "state"}}}},
			Triggers:    []*protocol.CapturedTrigger{{Name: "touch", Timing: "AFTER", Event: "INSERT", Body: "SELECT 1"}},
		}},
		Namespaces: []*protocol.DeclaredNamespace{{Name: "app", Comment: "application"}},
		Enums:      []*protocol.DeclaredEnum{{Name: "state", Schema: "app", Values: []string{"on", "off"}}},
		Views:      []*protocol.SQLView{{Schema: "app", Name: "visible", Body: "SELECT id FROM app.items"}, {Schema: "app", Name: "counted", Body: "SELECT count(*) FROM app.items", Materialized: true}},
		Sequences:  []*protocol.SQLSequence{{Schema: "app", Name: "ids", Increment: new(int64(2))}},
		Roles:      []*protocol.SQLRole{{Name: "reader", Login: true}},
		Grants: []*protocol.SQLGrant{
			{Role: "reader", Privileges: []string{"SELECT"}, Target: &protocol.Reference{Kind: "table", Schema: "app", Name: "items"}},
			{Role: "reader", Privileges: []string{"INSERT"}, Target: &protocol.Reference{Kind: "table", Schema: "app", Name: "items"}, Revoked: true},
		},
	}
}

// TestSQLSchemaFieldAudit fails when schemamodel.Database gains a field this
// audit does not place, and when a field the audit says a reading's common
// objects fill stays empty after mapping a reading that holds every one of
// them, or a field it says they leave alone is filled.
func TestSQLSchemaFieldAudit(t *testing.T) {
	c := qt.New(t)
	database, err := sqlSchemaCommon(fullSQLSchemaReply(), nil)
	c.Assert(err, qt.IsNil)
	reflected := reflect.ValueOf(database)
	var fields []string
	for i := range reflected.NumField() {
		name := reflected.Type().Field(i).Name
		fields = append(fields, name)
		entry, placed := sqlSchemaFieldHomes[name]
		c.Assert(placed, qt.IsTrue, qt.Commentf("schemamodel.Database.%s has no home in a SQL schema reading and no named refusal", name))
		c.Assert(!reflected.Field(i).IsZero(), qt.Equals, entry.common, qt.Commentf("schemamodel.Database.%s: %s", name, entry.home))
	}
	for name := range sqlSchemaFieldHomes {
		c.Assert(fields, qt.Contains, name, qt.Commentf("the audit places %s, which schemamodel.Database does not have", name))
	}
}

func TestSQLSchemaCommonMapsDeclaredObjects(t *testing.T) {
	c := qt.New(t)
	database, err := sqlSchemaCommon(fullSQLSchemaReply(), nil)
	c.Assert(err, qt.IsNil)
	c.Assert(database.Tables, qt.DeepEquals, []schemamodel.Table{{StructName: "app.items", Name: "items", Schema: "app", PrimaryKey: []string{"id"},
		PrimaryKeyParts: []schemamodel.PrimaryKeyPart{{Name: "id", Desc: true}}}})
	c.Assert(database.Fields[1], qt.DeepEquals, schemamodel.Field{StructName: "app.items", Name: "state", Type: "state", Enum: []string{"on", "off"}, Nullable: true})
	c.Assert(database.Enums, qt.HasLen, 1)
	c.Assert(database.Constraints[0].Table, qt.Equals, "app.items")
	c.Assert(database.Indexes[0].TableName, qt.Equals, "app.items")
	c.Assert(database.Triggers[0].Table, qt.Equals, "app.items")
	c.Assert(database.Views[0].Name, qt.Equals, "app.visible")
	c.Assert(database.MaterializedViews[0].Name, qt.Equals, "app.counted")
	c.Assert(*database.Sequences[0].Increment, qt.Equals, int64(2))
	c.Assert(database.Grants, qt.DeepEquals, []schemamodel.Grant{{Role: "reader", Privileges: []string{"SELECT"}, OnTable: "app.items"}})
	c.Assert(database.RevokedGrants, qt.DeepEquals, []schemamodel.Grant{{Role: "reader", Privileges: []string{"INSERT"}, OnTable: "app.items"}})
}

// TestSQLSchemaCommonRolesOwnTheirMemberships reads a document that declares a
// group with one member and a user it takes out of the group. A SQL document
// states a membership only by a statement, so every role it declares owns its
// memberships, the one in no group included: the comparison then revokes the
// membership the server still holds for the user. Read as a role that states
// nothing, the user would keep it and the plan would read as synced.
func TestSQLSchemaCommonRolesOwnTheirMemberships(t *testing.T) {
	c := qt.New(t)
	reply := &protocol.SQLSchema{Roles: []*protocol.SQLRole{
		{Name: "dropped", Login: true},
		{Name: "kept", MemberOf: []string{"crew"}},
		{Name: "crew", Group: true},
	}}

	database, err := sqlSchemaCommon(reply, nil)

	c.Assert(err, qt.IsNil)
	c.Assert(database.Roles, qt.DeepEquals, []schemamodel.Role{
		{Name: "dropped", Login: true, MemberOfStated: true},
		{Name: "kept", MemberOf: []string{"crew"}},
		{Name: "crew", Group: true, MemberOfStated: true},
	})
	for _, role := range database.Roles {
		c.Assert(role.OwnsMemberships(), qt.IsTrue, qt.Commentf("%s", role.Name))
	}
}

func TestSQLSchemaGrantTargets(t *testing.T) {
	for _, test := range []struct {
		name   string
		target *protocol.Reference
		want   schemamodel.Grant
	}{
		{"schema", &protocol.Reference{Kind: "schema", Name: "app"}, schemamodel.Grant{OnSchema: "app"}},
		{"sequence", &protocol.Reference{Kind: "sequence", Schema: "app", Name: "ids"}, schemamodel.Grant{OnSequence: "app.ids"}},
		{"database", &protocol.Reference{Kind: "database", Name: "local"}, schemamodel.Grant{OnDatabase: true}},
		{"routine", &protocol.Reference{Kind: "function", Schema: "app", Name: "f", Overload: []string{"integer", "text"}},
			schemamodel.Grant{OnRoutine: "app.f", RoutineArguments: "integer, text", RoutineKind: "FUNCTION"}},
		{"scheme object", &protocol.Reference{Kind: "topic", Schema: "app", Name: "events"}, schemamodel.Grant{OnObject: "app.events", ObjectKind: schemamodel.GrantObjectTopic}},
		{"scheme object of two words", &protocol.Reference{Kind: "coordination node", Schema: "app", Name: "locks"},
			schemamodel.Grant{OnObject: "app.locks", ObjectKind: schemamodel.GrantObjectCoordinationNode}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			grant, err := sqlGrant(&protocol.SQLGrant{Role: "reader", Privileges: []string{"USE"}, Target: test.target}, nil)
			c.Assert(err, qt.IsNil)
			test.want.Role, test.want.Privileges = "reader", []string{"USE"}
			c.Assert(grant, qt.DeepEquals, test.want)
		})
	}
}

// A provider-owned database-wide object treats dots as literal name
// characters. The SQL schema adapter must keep that spelling through its
// host model and back into a provider grant target.
func TestSQLSchemaDatabaseWideGrantKeepsLiteralName(t *testing.T) {
	c := qt.New(t)
	description := scopeDescription()
	description.Engines[0].ScopeSelections[1].GrantObjectType = "RESOURCE POOL"
	selections, err := newScopeSelections(description)
	c.Assert(err, qt.IsNil)
	reply := &protocol.SQLSchema{Grants: []*protocol.SQLGrant{{Role: "etl", Privileges: []string{"YDB.GRANULAR.SELECT_ROW"},
		Target: &protocol.Reference{Kind: "resource pool", Name: "batch.v2"}}}}

	database, err := sqlSchemaCommon(reply, selections)

	c.Assert(err, qt.IsNil)
	c.Assert(database.Grants, qt.DeepEquals, []schemamodel.Grant{{Role: "etl", Privileges: []string{"YDB.GRANULAR.SELECT_ROW"},
		OnObject: "batch.v2", ObjectKind: schemamodel.GrantObjectResourcePool}})
	target := &target{host: &Host{selections: selections}, engine: description.Engines[0]}
	wire, err := target.declaredGrant(database.Grants[0])
	c.Assert(err, qt.IsNil)
	c.Assert(wire.GetTarget().GetSchema(), qt.Equals, "")
	c.Assert(wire.GetTarget().GetName(), qt.Equals, "batch.v2")
}

func TestSQLSchemaRefusesWhatTheModelCannotHold(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(*protocol.SQLSchema)
	}{
		{"table facets", func(s *protocol.SQLSchema) {
			s.Tables[0].Features = &protocol.CapturedFeatures{Facets: &protocol.ComparisonState{Representation: protocol.ValueInput_DESIRED}}
		}},
		{"trigger in another schema", func(s *protocol.SQLSchema) { s.Tables[0].Triggers[0].Schema = "other" }},
		{"materialized view with check option", func(s *protocol.SQLSchema) { s.Views[1].WithCheck = true }},
		{"grant on an unknown kind", func(s *protocol.SQLSchema) { s.Grants[0].Target.Kind = "gadget" }},
		{"grant on a qualified path", func(s *protocol.SQLSchema) { s.Grants[0].Target.Path = []string{"dir"} }},
		{"argument types of a table", func(s *protocol.SQLSchema) { s.Grants[0].Target.Overload = []string{"integer"} }},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			reply := fullSQLSchemaReply()
			test.change(reply)
			database, err := sqlSchemaCommon(reply, nil)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(database, qt.DeepEquals, schemamodel.Database{})
		})
	}
}

// TestSQLSchemaRefusesTheSettingsOfAView names the view whose desired facets
// the reading carries, and its kind, rather than read the view without them.
// A provider cannot reach this refusal while the host does not negotiate
// schema.common-view-facets, because the SDK refuses the reply first, so only
// the mapping itself can show it.
func TestSQLSchemaRefusesTheSettingsOfAView(t *testing.T) {
	for _, test := range []struct {
		name string
		view int
		want string
	}{
		{"view", 0, `.*does not support settings of view "app.visible" in a SQL schema reading`},
		{"materialized view", 1, `.*does not support settings of materialized view "app.counted" in a SQL schema reading`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			reply := fullSQLSchemaReply()
			reply.Views[test.view].Features = &protocol.CapturedFeatures{Facets: &protocol.ComparisonState{Representation: protocol.ValueInput_DESIRED}}
			database, err := sqlSchemaCommon(reply, nil)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(database, qt.DeepEquals, schemamodel.Database{})
		})
	}
}

// sqlFacetSemantics are case-insensitive rules, so a facet's owner and its
// declaration may spell one name two ways, with app the default schema.
func sqlFacetSemantics() identifier.Semantics {
	return identifier.Semantics{DefaultSchema: "app", TableNames: identifier.ComparisonASCIIInsensitive, ColumnNames: identifier.ComparisonASCIIInsensitive,
		IndexNames: identifier.ComparisonASCIIInsensitive, IndexNamespace: identifier.IndexNamespaceTable}
}

// TestSQLSchemaFacetSlot_HappyPath finds the facets of the table, column or
// index a facet's owner names, under the engine's rules, with an empty
// schema read as the default one.
func TestSQLSchemaFacetSlot_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name  string
		owner *protocol.Reference
		want  string
	}{
		{"a table", &protocol.Reference{Kind: "table", Schema: "app", Name: "ITEMS"}, "table items"},
		{"a table of the default schema", &protocol.Reference{Kind: "table", Name: "items"}, "table items"},
		{"a column", &protocol.Reference{Kind: "column", Schema: "app", Path: []string{"items"}, Name: "STATE"}, "column state"},
		{"an index", &protocol.Reference{Kind: "index", Schema: "app", Path: []string{"Items"}, Name: "by_state"}, "index by_state"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database, err := sqlSchemaCommon(fullSQLSchemaReply(), nil)
			c.Assert(err, qt.IsNil)
			slots := map[string]*schemaext.Facets{"table items": &database.Tables[0].Facets, "column state": &database.Fields[1].Facets,
				"index by_state": &database.Indexes[0].Facets}
			slot, err := sqlFacetSlot(&database, sqlFacetSemantics(), test.owner)
			c.Assert(err, qt.IsNil)
			c.Assert(slot, qt.Equals, slots[test.want])
		})
	}
}

// The SDK refuses such an owner before the host sees it; the host refuses it
// again rather than drop the facet, should the two rules ever disagree.
func TestSQLSchemaFacetSlot_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name    string
		owner   *protocol.Reference
		wantErr string
	}{
		{"an undeclared table", &protocol.Reference{Kind: "table", Schema: "app", Name: "other"}, `.*a SQL schema facet names no declared table`},
		{"a table of another schema", &protocol.Reference{Kind: "table", Schema: "audit", Name: "items"}, `.*a SQL schema facet names no declared table`},
		{"an undeclared column", &protocol.Reference{Kind: "column", Schema: "app", Path: []string{"items"}, Name: "other"},
			`.*a SQL schema facet names no declared column of table "app\.items"`},
		{"an undeclared index", &protocol.Reference{Kind: "index", Schema: "app", Path: []string{"items"}, Name: "other"},
			`.*a SQL schema facet names no declared index of table "app\.items"`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database, err := sqlSchemaCommon(fullSQLSchemaReply(), nil)
			c.Assert(err, qt.IsNil)
			slot, err := sqlFacetSlot(&database, sqlFacetSemantics(), test.owner)
			c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(slot, qt.IsNil)
		})
	}
}

func TestSQLSchemaRefusesAnEnumDeclaredTwiceDifferently(t *testing.T) {
	c := qt.New(t)
	reply := fullSQLSchemaReply()
	reply.Enums[0].Values = []string{"on"}
	database, err := sqlSchemaCommon(reply, nil)
	c.Assert(err, qt.ErrorMatches, `.*declares enum "app.state" twice, differently`)
	c.Assert(database, qt.DeepEquals, schemamodel.Database{})
}

func sqlRefusalRequest() *protocol.ReadSQLSchemaRequest {
	return &protocol.ReadSQLSchemaRequest{Documents: []*protocol.SQLDocument{
		{Id: "1", Path: "one.sql", Text: "a\nbc d\n"},
		{Id: "2", Path: "two.sql", Text: "ab\ncd\nefgh ijkl\n"},
	}}
}

func sqlDiagnostic(code protocol.SQLDiagnostic_Code, severity protocol.SQLDiagnostic_Severity, document string, offset uint64, message string) *protocol.SQLDiagnostic {
	return &protocol.SQLDiagnostic{Code: code, Severity: severity, DocumentId: document, Message: message, Span: &protocol.SourceSpan{
		Start: &protocol.SourcePosition{ByteOffset: offset, Line: 2, Column: 3}, End: &protocol.SourcePosition{ByteOffset: offset + 4, Line: 2, Column: 7},
	}}
}

// TestSQLSchemaRefusalNamesTheFirstError prints the first error, not the first
// diagnostic, in the shared parser's layout under its document's path, and
// keeps every diagnostic for a JSON report.
func TestSQLSchemaRefusalNamesTheFirstError(t *testing.T) {
	c := qt.New(t)
	reply := &protocol.SQLSchema{Diagnostics: []*protocol.SQLDiagnostic{
		sqlDiagnostic(protocol.SQLDiagnostic_INVALID, protocol.SQLDiagnostic_WARNING, "1", 5, "first warning"),
		sqlDiagnostic(protocol.SQLDiagnostic_UNSUPPORTED, protocol.SQLDiagnostic_ERROR, "2", 9, "unsupported statement GRANT"),
		sqlDiagnostic(protocol.SQLDiagnostic_SYNTAX, protocol.SQLDiagnostic_ERROR, "1", 1, "second error"),
	}}

	err := sqlSchemaRefusal(sqlRefusalRequest(), reply)

	c.Assert(err, qt.ErrorMatches, `two.sql: line 3, column 4: unsupported statement GRANT`)
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	refusal, ok := errors.AsType[*providerdiagnostic.SchemaRefusal](err)
	c.Assert(ok, qt.IsTrue)
	c.Assert(refusal.Diagnostics, qt.HasLen, 3)
	c.Assert(refusal.Diagnostics[0], qt.DeepEquals, providerdiagnostic.SchemaDiagnostic{Code: "invalid", Severity: "warning", Path: "one.sql", Message: "first warning",
		Start: providerdiagnostic.SchemaPosition{Offset: 5, Line: 2, Column: 3}, End: providerdiagnostic.SchemaPosition{Offset: 9, Line: 2, Column: 7}})
}

// The wire's column counts bytes. The sentence counts characters from the
// diagnostic's offset, as the shared parser does for the same file, and the
// report keeps what the provider said.
func TestSQLSchemaRefusalCountsItsColumnInCharacters(t *testing.T) {
	c := qt.New(t)
	const text = "-- заметка\nCREATE TABLE заказы BOGUS;\n"
	const offset = 44
	c.Assert(text[offset:], qt.Equals, "BOGUS;\n")
	request := &protocol.ReadSQLSchemaRequest{Documents: []*protocol.SQLDocument{{Id: "1", Path: "one.sql", Text: text}}}
	reply := &protocol.SQLSchema{Diagnostics: []*protocol.SQLDiagnostic{{
		Code: protocol.SQLDiagnostic_SYNTAX, Severity: protocol.SQLDiagnostic_ERROR, DocumentId: "1", Message: "unexpected BOGUS",
		Span: &protocol.SourceSpan{
			Start: &protocol.SourcePosition{ByteOffset: offset, Line: 2, Column: 27},
			End:   &protocol.SourcePosition{ByteOffset: offset + 5, Line: 2, Column: 32},
		},
	}}}

	err := sqlSchemaRefusal(request, reply)

	c.Assert(err, qt.ErrorMatches, `one.sql: line 2, column 21: unexpected BOGUS`)
	at, ok := errors.AsType[*ptaherr.ParseError](err)
	c.Assert(ok, qt.IsTrue)
	c.Assert(at.Offset, qt.Equals, offset)
	refusal, ok := errors.AsType[*providerdiagnostic.SchemaRefusal](err)
	c.Assert(ok, qt.IsTrue)
	c.Assert(refusal.Diagnostics[0].Start, qt.Equals, providerdiagnostic.SchemaPosition{Offset: offset, Line: 2, Column: 27})
}

func TestSQLSchemaRefusalOfASyntaxErrorIsNotAnUnsupportedFeature(t *testing.T) {
	c := qt.New(t)
	reply := &protocol.SQLSchema{Diagnostics: []*protocol.SQLDiagnostic{sqlDiagnostic(protocol.SQLDiagnostic_SYNTAX, protocol.SQLDiagnostic_ERROR, "1", 1, "expected a name")}}

	err := sqlSchemaRefusal(sqlRefusalRequest(), reply)

	c.Assert(err, qt.ErrorMatches, `one.sql: line 1, column 2: expected a name`)
	c.Assert(err, qt.Not(qt.ErrorIs), ptaherr.ErrUnsupportedFeature)
}

func TestSQLSchemaRefusesAReadingWithWarnings(t *testing.T) {
	c := qt.New(t)
	reply := &protocol.SQLSchema{Complete: true, Diagnostics: []*protocol.SQLDiagnostic{sqlDiagnostic(protocol.SQLDiagnostic_INVALID, protocol.SQLDiagnostic_WARNING, "2", 4, "deprecated")}}

	err := sqlSchemaRefusal(sqlRefusalRequest(), reply)

	c.Assert(err, qt.ErrorMatches, `two.sql: line 2, column 2: the provider reported a warning, which Ptah does not report for a SQL schema reading yet; the first: deprecated`)
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
}

func sqlDocumentTarget() *target {
	engine := &protocol.Engine{Id: "fixture", DefaultSchema: "main", Features: []string{provider.ReadSQLSchemaFeature},
		Identifiers: &protocol.IdentifierRules{TableNames: protocol.IdentifierRules_EXACT, ColumnNames: protocol.IdentifierRules_EXACT, IndexNames: protocol.IdentifierRules_EXACT, IndexNamespace: protocol.IdentifierRules_TABLE},
		SqlSchema:   &protocol.SQLSchemaDeclaration{Mode: protocol.SQLSchemaDeclaration_DOCUMENT, HeaderKinds: []string{"topic"}}}
	description := &protocol.Description{ProviderId: "example.org/fixture", Engines: []*protocol.Engine{engine}}
	host := &Host{description: description, targets: make(map[string]*target)}
	host.targets["fixture"] = &target{host: host, engine: engine}
	return host.targets["fixture"]
}

// TestSQLSchemaRequestSendsTheEnginesHeaderEntries sends the documents in
// order, names a document without a path by its place, and sends the header
// entries of the engine's kinds alone. The reader decodes the header again for
// the common kinds and refuses a kind nobody reads.
func TestSQLSchemaRequestSendsTheEnginesHeaderEntries(t *testing.T) {
	c := qt.New(t)
	request, err := sqlDocumentTarget().sqlSchemaRequest(sqlext.GrammarRequest{Target: "fixture", DatabasePath: "/local", Files: []sqlext.SourceFile{
		{Path: "a.sql", Text: "-- ptah:not-described TOPIC \"events\"\n-- ptah:not-described view\n-- ptah:not-described changefeed\nCREATE TOPIC x;"},
		{Text: "-- ptah:not-described topic\n"},
	}})
	c.Assert(err, qt.IsNil)
	c.Assert(request.GetDatabasePath(), qt.Equals, "/local")
	c.Assert(request.GetDocuments(), qt.HasLen, 2)
	c.Assert(request.GetDocuments()[1].GetPath(), qt.Equals, "document 2")
	c.Assert(request.GetIdentifiers().GetDefaultSchema(), qt.Equals, "main")
	c.Assert(request.GetLimits(), qt.HasLen, 2)
	c.Assert(proto.Equal(request.GetLimits()[0], &protocol.SchemaCoverageLimit{Kind: "topic", Name: "events"}), qt.IsTrue)
	c.Assert(proto.Equal(request.GetLimits()[1], &protocol.SchemaCoverageLimit{Kind: "topic"}), qt.IsTrue)
	_, err = sqlDocumentTarget().sqlSchemaRequest(sqlext.GrammarRequest{Target: "other"})
	c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
}

func TestSQLHeaderKindsAreTheProvidersOwn(t *testing.T) {
	for _, test := range []struct {
		name string
		kind string
	}{
		{"common kind", "view"},
		{"two words", "topic name"},
		{"quoted", `topic"`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			description := sqlDocumentTarget().host.description
			description.Engines[0].SqlSchema.HeaderKinds = []string{test.kind}
			c.Assert(checkSQLHeaderKinds(description), qt.ErrorIs, provider.ErrProtocol)
		})
	}
	c := qt.New(t)
	c.Assert(checkSQLHeaderKinds(sqlDocumentTarget().host.description), qt.IsNil)
}

func TestSQLExtensionsServeDocumentEnginesAlone(t *testing.T) {
	c := qt.New(t)
	host := sqlDocumentTarget().host
	fragments := &protocol.Engine{Id: "fragments"}
	host.description.Engines = append(host.description.Engines, fragments)
	host.targets["fragments"] = &target{host: host, engine: fragments}
	extensions := host.sqlExtensions()
	c.Assert(extensions, qt.HasLen, 1)
	c.Assert(extensions[0].Owner, qt.Equals, "example.org/fixture")
	c.Assert(extensions[0].Targets, qt.DeepEquals, []string{"fixture"})
	c.Assert(extensions[0].Grammar, qt.IsNotNil)
	c.Assert(extensions[0].Header, qt.HasLen, 1)
	c.Assert(string(extensions[0].Header[0]), qt.Equals, "topic")
}

// TestSQLExtensionsCarryTheStatementFactsAnEngineStates gives an engine that
// reads the shared grammar and states a statement fact an extension of its
// own, with the fact and no syntax, so the SQL reader follows the fact for its
// documents. An engine that states nothing gets no extension; see
// TestSQLExtensionsServeDocumentEnginesAlone.
func TestSQLExtensionsCarryTheStatementFactsAnEngineStates(t *testing.T) {
	c := qt.New(t)
	host := sqlDocumentTarget().host
	fragments := &protocol.Engine{Id: "fragments", SqlSchema: &protocol.SQLSchemaDeclaration{Mode: protocol.SQLSchemaDeclaration_FRAGMENTS,
		DropViewIfExistsSkipsOtherKinds: true}}
	host.description.Engines = append(host.description.Engines, fragments)
	host.targets["fragments"] = &target{host: host, engine: fragments}

	extensions := host.sqlExtensions()

	c.Assert(extensions, qt.HasLen, 2)
	c.Assert(extensions[1].Owner, qt.Equals, "example.org/fixture")
	c.Assert(extensions[1].Targets, qt.DeepEquals, []string{"fragments"})
	c.Assert(extensions[1].Statements, qt.Equals, sqlext.StatementFacts{DropViewIfExistsSkipsOtherKinds: true})
	c.Assert(extensions[1].Grammar, qt.IsNil)
	c.Assert(extensions[1].Patterns, qt.HasLen, 0)
}

// TestSQLSchemaCommonHoldsTheRolePasswordAReadingReturns puts the password a
// reading returns for a role into the model, where a Go, YAML or HCL source
// puts its own, so the plan binds it as an execution input.
func TestSQLSchemaCommonHoldsTheRolePasswordAReadingReturns(t *testing.T) {
	c := qt.New(t)
	reply := &protocol.SQLSchema{Complete: true, Roles: []*protocol.SQLRole{
		{Name: "app", Login: true, PasswordDeclared: true, Password: "s3cret-pw"},
		{Name: "reader", Login: true},
	}}

	database, err := sqlSchemaCommon(reply, nil)

	c.Assert(err, qt.IsNil)
	c.Assert(database.Roles, qt.DeepEquals, []schemamodel.Role{
		{Name: "app", Login: true, Password: "s3cret-pw", MemberOfStated: true},
		{Name: "reader", Login: true, MemberOfStated: true},
	})
}

func TestContractIdentityBindsHowSQLDocumentsAreRead(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(*protocol.Engine)
	}{
		{"mode", func(engine *protocol.Engine) { engine.SqlSchema.Mode = protocol.SQLSchemaDeclaration_FRAGMENTS }},
		{"header kinds", func(engine *protocol.Engine) { engine.SqlSchema.HeaderKinds = []string{"secret"} }},
		{"declaration", func(engine *protocol.Engine) { engine.SqlSchema = nil }},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := modelIdentityTarget()
			target.engine.SqlSchema = &protocol.SQLSchemaDeclaration{Mode: protocol.SQLSchemaDeclaration_DOCUMENT, HeaderKinds: []string{"topic"}}
			before, err := target.identity(nil)
			c.Assert(err, qt.IsNil)
			test.change(target.engine)
			after, err := target.identity(nil)
			c.Assert(err, qt.IsNil)
			c.Assert(after.ContractSHA256, qt.Not(qt.Equals), before.ContractSHA256)
		})
	}
}

// sqlCoverageTarget registers one desired model of the fixture engine, written
// in SQL there and not in SQL on each engine of withoutSQL.
func sqlCoverageTarget(withoutSQL ...string) *target {
	selected := sqlDocumentTarget()
	model := &protocol.ValueModel{Kind: "example.org/fixture/topic", Representation: protocol.ValueInput_DESIRED, SourceFormats: []protocol.SourceDocument_Format{protocol.SourceDocument_SQL}}
	contract := &modelContract{key: modelKey{kind: "example.org/fixture/topic", representation: schemaext.Desired}, engines: map[string]*protocol.ValueModel{"fixture": model}, signature: "sha256:topic"}
	for _, engine := range withoutSQL {
		contract.engines[engine] = &protocol.ValueModel{Kind: model.Kind, Representation: model.Representation}
	}
	selected.host.models = map[modelKey]*modelContract{contract.key: contract}
	return selected
}

func sqlCoverageReply(state protocol.ModelKnowledge_State) *protocol.ModelCoverage {
	return &protocol.ModelCoverage{Representation: protocol.ValueInput_DESIRED,
		Kinds: []*protocol.ModelKindCoverage{{Model: &protocol.ValueModel{Kind: "example.org/fixture/topic"}, Knowledge: &protocol.ModelKnowledge{State: state, Reason: "the header leaves it undescribed"}}},
		Subjects: []*protocol.ModelSubjectCoverage{{Kind: "example.org/fixture/topic", Subject: &protocol.Reference{Kind: "example.org/fixture/topic", Name: "events"},
			NormalizedSubject: &protocol.Reference{Kind: "example.org/fixture/topic", Name: "events"}, Knowledge: &protocol.ModelKnowledge{State: protocol.ModelKnowledge_UNINSPECTED, Reason: "kept"}}}}
}

// TestSQLCoverageKeepsWhatTheReadingStates keeps the knowledge the provider
// states for a kind and a subject, an undescribed one included, where the
// claim of other source formats would read a kind as complete.
func TestSQLCoverageKeepsWhatTheReadingStates(t *testing.T) {
	for _, test := range []struct {
		name       string
		state      protocol.ModelKnowledge_State
		withoutSQL []string
		want       schemaext.KnowledgeState
	}{
		{"complete", protocol.ModelKnowledge_COMPLETE, nil, schemaext.Complete},
		{"undescribed by the header", protocol.ModelKnowledge_UNINSPECTED, nil, schemaext.Uninspected},
		{"not SQL on another engine", protocol.ModelKnowledge_COMPLETE, []string{"other"}, schemaext.Uninspected},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			claim, err := sqlCoverageTarget(test.withoutSQL...).sqlCoverage(sqlCoverageReply(test.state))
			c.Assert(err, qt.IsNil)
			c.Assert(claim.Representation(), qt.Equals, schemaext.Desired)
			c.Assert(claim.KindRecords(), qt.HasLen, 1)
			c.Assert(claim.Lookup("example.org/fixture/topic", objectidentity.ID{Kind: "example.org/fixture/topic", Name: objectidentity.Part{Source: "other", Normalized: "other"}}).State, qt.Equals, test.want)
			c.Assert(claim.SubjectRecords(), qt.HasLen, 1)
			c.Assert(claim.SubjectRecords()[0].Knowledge, qt.DeepEquals, schemaext.Knowledge{State: schemaext.Uninspected, Reason: "kept"})
		})
	}
}

func TestSQLCoverageRefusesNamespaceRegions(t *testing.T) {
	c := qt.New(t)
	reply := sqlCoverageReply(protocol.ModelKnowledge_COMPLETE)
	reply.Kinds[0].Regions = []*protocol.ModelNamespaceKnowledge{{}}
	claim, err := sqlCoverageTarget().sqlCoverage(reply)
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(claim.Representation(), qt.Equals, schemaext.Representation(""))
}

func TestSQLSchemaColumnGrants(t *testing.T) {
	c := qt.New(t)
	table := &protocol.Reference{Kind: "table", Name: "items"}
	read := &protocol.SQLGrant{Target: table, Role: "reader", Privileges: []string{"SELECT"}, Columns: []string{"id"}}
	write := &protocol.SQLGrant{Target: table, Role: "reader", Privileges: []string{"UPDATE"}, Columns: []string{"name"}, Revoked: true}
	model, err := sqlSchemaCommon(&protocol.SQLSchema{Grants: []*protocol.SQLGrant{read, write}}, nil)
	c.Assert(err, qt.IsNil)
	read.Columns[0], write.Columns[0] = "changed", "changed"
	c.Assert(model.Grants, qt.HasLen, 1)
	c.Assert(model.RevokedGrants, qt.HasLen, 1)
	c.Assert(model.Grants[0].Columns, qt.DeepEquals, []string{"id"})
	c.Assert(model.RevokedGrants[0].Columns, qt.DeepEquals, []string{"name"})
	declared, err := commonObjectTarget(everyCommonKind...).declaredCommonObjects(&model)
	c.Assert(err, qt.IsNil)
	c.Assert(declared.GetGrants()[0].GetColumns(), qt.DeepEquals, []string{"id"})
	c.Assert(declared.GetGrants()[1].GetColumns(), qt.DeepEquals, []string{"name"})
	c.Assert(declared.GetGrants()[1].GetRevoked(), qt.IsTrue)
}

func TestSQLSchemaGrantRefusals(t *testing.T) {
	for _, tt := range []struct {
		name  string
		grant *protocol.SQLGrant
		want  string
	}{
		{name: "non-table columns", grant: &protocol.SQLGrant{Target: &protocol.Reference{Kind: "schema"}, Columns: []string{"id"}}, want: ".*column list.*schema.*"},
		{name: "option only", grant: &protocol.SQLGrant{Target: &protocol.Reference{Kind: "table"}, Revoked: true, WithGrantOption: true}, want: ".*REVOKE GRANT OPTION FOR.*"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := sqlGrant(tt.grant, nil)
			c.Assert(err, qt.ErrorMatches, tt.want)
		})
	}
}

// TestSQLCommonFieldHomes checks the wire side of TestSQLSchemaFieldAudit.
// Each row names the fields a projection consumes, including fields it
// refuses. An added field must get a home even when it adds no collection
// to schemamodel.Database.
func TestSQLCommonFieldHomes(t *testing.T) {
	tests := []struct {
		message proto.Message
		home    string
		fields  string
	}{
		{&protocol.SQLSchema{}, "sqlSchemaResult and the response checks",
			"complete tables native_objects declarations coverage diagnostics namespaces enums views sequences roles grants traces facets"},
		{&protocol.DeclaredTable{}, "addSQLTable, which refuses captured features",
			"name schema engine collation comment primary_key primary_key_name primary_key_parts primary_key_include primary_key_method primary_key_comment primary_key_deferrable primary_key_initially checks custom_sql depends_on columns enums constraints indexes triggers features"},
		{&protocol.DeclaredKeyPart{}, "Table.PrimaryKeyParts", "column descending prefix"},
		{&protocol.DeclaredColumn{}, "sqlField",
			"name type type_raw_sql type_is_declared_text nullable primary auto_increment identity_generation identity_start identity_increment identity_options unique unique_expression default_value default_set default_expression foreign_reference foreign_key_name on_delete on_update deferrable initially foreign_key_match foreign_key_not_enforced enum_values check check_name check_not_enforced not_null_constraint_name generated_expression generated_kind collation comment"},
		{&protocol.DeclaredEnum{}, "addSQLEnum", "name schema values comment"},
		{&protocol.DeclaredConstraint{}, "sqlConstraint",
			"name type table using_method check_expression columns include_columns nulls_distinct foreign_table foreign_column foreign_columns on_delete on_update deferrable initially match not_enforced not_valid requires comment"},
		{&protocol.DeclaredIndex{}, "sqlIndex",
			"name fields parts unique comment invisible nulls_distinct type condition concurrently operator include_columns storage_parameters table_name requires"},
		{&protocol.CapturedIndexPart{}, "Index.Parts", "column expression descending nulls operator_class prefix"},
		{&protocol.CapturedTrigger{}, "addSQLTable, which refuses a different schema",
			"name schema table timing event for_each body comment when old_table new_table execute_function targets"},
		{&protocol.ComparisonIdentity{}, "boundIdentities", "kind database catalog schema path parent name signature"},
		{&protocol.ComparisonPart{}, "bound identity components", "source normalized quoted defaulted"},
		{&protocol.DeclaredNamespace{}, "Schemas with the name as the namespace identity", "subject name comment charset collation"},
		{&protocol.SQLView{}, "addSQLView, which refuses captured features", "schema name body materialized with_check comment attributes depends_on features check_option"},
		{&protocol.SQLSequence{}, "Sequences", "schema name as_type start increment min_value max_value cache cycle owned_by comment"},
		{&protocol.SQLRole{}, "Roles, with password_declared checked against password by the reader", "name login superuser create_db create_role inherit replication comment group member_of password_declared password"},
		{&protocol.SQLGrant{}, "sqlGrant and the Grants or Revokes collection", "role privileges target with_grant_option revoked comment columns"},
		// The engine and display name are context. sqlGrant rejects a
		// database, catalog or path and restricts overloads to routines.
		{&protocol.Reference{}, "sqlGrant target", "engine database catalog schema path kind name overload display_name"},
	}
	for _, test := range tests {
		desc := test.message.ProtoReflect().Descriptor()
		t.Run(string(desc.Name()), func(t *testing.T) {
			c := qt.New(t)
			fields := desc.Fields()
			names := make([]string, fields.Len())
			for i := range names {
				names[i] = string(fields.Get(i).Name())
			}
			c.Assert(names, qt.ContentEquals, strings.Fields(test.fields), qt.Commentf("account for each field in %s or refuse it by name", test.home))
		})
	}
}
