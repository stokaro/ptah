package shadow

// White-box testing required: mismatch collection turns a schema diff into the
// deterministic list the verification error carries, and the ordering and
// qualification it applies are not observable without calling it directly.

import (
	"reflect"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/coverage"
	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/feature/pgdefaultprivilege"
	"ptah.run/feature/pgtype"
	"ptah.run/migration/schemadiff"
)

// A privilege on a column names the column: two grants of one privilege on
// one table, each on its own column, are two mismatches a reader can tell
// apart, in column order.
func TestCollectMismatches_NamesTheColumnOfAColumnGrant(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{GrantsRemoved: []difftypes.GrantRef{
		{Role: "app", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "users", Column: "secret"},
		{Role: "app", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "users", Column: "id"},
		{Role: "app", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "users"},
	}}

	c.Assert(collectMismatches(diff), qt.DeepEquals, []Mismatch{
		{Kind: "extra_grant", Object: "app SELECT ON TABLE users", Message: "extra grant app SELECT ON TABLE users"},
		{Kind: "extra_grant", Object: "app SELECT ON TABLE users (id)", Message: "extra grant app SELECT ON TABLE users (id)"},
		{Kind: "extra_grant", Object: "app SELECT ON TABLE users (secret)", Message: "extra grant app SELECT ON TABLE users (secret)"},
	})
}

// Every adjustment reaches shadow verification with its role identity and
// privilege names. A mismatch without its rights cannot explain a failed apply.
func TestCollectMismatches_ReportsEveryDefaultPrivilegeDirection(t *testing.T) {
	c := qt.New(t)
	ref := defaultPrivilegeSubject("app_owner")
	diff := &difftypes.SchemaDiff{FeatureChanges: []schemaext.ChangeRecord{{Subject: ref, Value: &pgdefaultprivilege.Change{
		Granted: []pgdefaultprivilege.Grant{{Privilege: "SELECT"}}, Revoked: []pgdefaultprivilege.Grant{{Privilege: "INSERT"}},
		GrantOptionsAdded: []string{"UPDATE"}, GrantOptionsRevoked: []string{"DELETE"},
	}}}}
	detail := "grant SELECT; revoke INSERT; grant option UPDATE; revoke grant option DELETE"
	c.Assert(collectMismatches(diff), qt.DeepEquals, []Mismatch{{
		Kind: "feature_mismatch", Object: ref.String(), Changes: map[string]string{string(pgdefaultprivilege.ChangeKind): detail},
		Message: "feature mismatch " + ref.String() + ": " + string(pgdefaultprivilege.ChangeKind) + " " + detail,
	}})
}

func TestCollectMismatches_OrdersDefaultPrivilegesByTheirIdentity(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{FeatureChanges: []schemaext.ChangeRecord{
		{Subject: defaultPrivilegeSubject("beta_owner"), Value: &pgdefaultprivilege.Change{Granted: []pgdefaultprivilege.Grant{{Privilege: "SELECT"}}}},
		{Subject: defaultPrivilegeSubject("alpha_owner"), Value: &pgdefaultprivilege.Change{Granted: []pgdefaultprivilege.Grant{{Privilege: "SELECT"}}}},
	}}
	got := collectMismatches(diff)
	c.Assert(got, qt.HasLen, 2)
	c.Assert(got[0].Object, qt.Equals, defaultPrivilegeSubject("alpha_owner").String())
	c.Assert(got[1].Object, qt.Equals, defaultPrivilegeSubject("beta_owner").String())
}

func defaultPrivilegeSubject(grantor string) objectidentity.ID {
	return must.Must(pgdefaultprivilege.Ref(pgdefaultprivilege.Identity{Grantor: grantor, Schema: "app", ObjectType: "TABLES", Grantee: "app_reader"}, identifier.ForDialect("postgres")))
}

func TestCollectMismatches_ReportsQualifiedIndex(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{}
	diff.SetIndexAdditions(difftypes.IndexChanges{
		{Index: schemamodel.Index{Name: "idx_shared", Fields: []string{"code"}}, TableName: "users"},
		{Index: schemamodel.Index{Name: "idx_shared", Fields: []string{"code"}}, TableName: "orders"},
	})

	got := collectMismatches(diff)

	c.Assert(got, qt.DeepEquals, []Mismatch{
		{
			Kind:    "missing_index",
			Table:   "orders",
			Object:  "orders.idx_shared",
			Message: "missing index orders.idx_shared",
		},
		{
			Kind:    "missing_index",
			Table:   "users",
			Object:  "users.idx_shared",
			Message: "missing index users.idx_shared",
		},
	})
}

// TestNewBaselineMismatchError_ReportsWhatTheTargetReadCouldNotCheck holds the
// baseline to the objects the replay created and the target read could not
// see. They are mismatches, one each after the differences, and without a
// difference they are the whole error rather than a pass (stokaro/ptah#3844).
func TestNewBaselineMismatchError_ReportsWhatTheTargetReadCouldNotCheck(t *testing.T) {
	withheld := coverage.Refused(coverage.Role)
	withheld.Name = "reporter"
	undecided := Mismatch{
		Kind:   "undecided_object",
		Object: "reporter",
		Message: "undecided role reporter: the target database does not describe role objects" +
			" because the read was refused the catalog that would have listed them",
	}
	tests := []struct {
		name string
		diff *difftypes.SchemaDiff
		want []Mismatch
	}{
		{
			name: "nothing differs",
			diff: &difftypes.SchemaDiff{},
			want: []Mismatch{undecided},
		},
		{
			name: "a missing table beside it",
			diff: &difftypes.SchemaDiff{TablesAdded: difftypes.TableChanges{{Name: "notes"}}},
			want: []Mismatch{
				{Kind: "missing_table", Table: "notes", Object: "notes", Message: "missing table notes"},
				undecided,
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := newBaselineMismatchError(test.diff, schemadiff.Diagnostics{Common: []coverage.Object{withheld}})

			c.Assert(err.Result.Stage, qt.Equals, "schema-match")
			c.Assert(err.Result.Mismatches, qt.DeepEquals, test.want)
		})
	}
}

// TestCollectMismatches_DescribesAViewsOwnerChange holds the detail of a
// mismatch that is only an owner change, such as a refresh schedule a replay
// did not reproduce. Without it the mismatch named the view and nothing it
// differs in (stokaro/ptah#4278).
func TestCollectMismatches_DescribesAViewsOwnerChange(t *testing.T) {
	c := qt.New(t)
	refresh := schemaext.ChangeRecord{
		Subject: objectidentity.NewBuilder(identifier.ForDialect("clickhouse")).SchemaScopedParts(objectidentity.KindMatView, "", "daily"),
		Value: &chdiff.Refresh{
			Before: &chschema.ObservedRefresh{Schedule: chschema.Schedule{Mode: chschema.RefreshEvery, Interval: "1 HOUR"}},
			After:  &chschema.DesiredRefresh{Schedule: chschema.Schedule{Mode: chschema.RefreshEvery, Interval: "2 HOUR"}},
		},
	}
	diff := &difftypes.SchemaDiff{MaterializedViewsModified: []difftypes.MaterializedViewDiff{
		{ViewName: "daily", Changes: make(map[string]string), FeatureChanges: []schemaext.ChangeRecord{refresh}},
	}}

	got := collectMismatches(diff)

	c.Assert(got, qt.HasLen, 1)
	c.Assert(got[0].Message, qt.Equals, "materialized view mismatch daily: ptah.run/clickhouse/refresh-change EVERY 1 HOUR -> EVERY 2 HOUR")
	c.Assert(got[0].Changes, qt.DeepEquals, map[string]string{"ptah.run/clickhouse/refresh-change": "EVERY 1 HOUR -> EVERY 2 HOUR"})
}

// A plain view that differs only in an owner's setting says which one. Without
// the detail the mismatch names the view and nothing it differs in.
func TestCollectMismatches_DescribesAPlainViewsOwnerChange(t *testing.T) {
	c := qt.New(t)
	security := schemaext.ChangeRecord{
		Subject: objectidentity.NewBuilder(identifier.ForDialect("clickhouse")).SchemaScopedParts(objectidentity.KindView, "", "recent"),
		Value: chdiff.NewViewSecurity(objectidentity.KindView,
			&chschema.ObservedViewSecurity{ViewSecurity: chschema.ViewSecurity{Mode: chschema.SecurityNone}},
			&chschema.DesiredViewSecurity{ViewSecurity: chschema.ViewSecurity{Mode: chschema.SecurityInvoker}},
		),
	}
	diff := &difftypes.SchemaDiff{ViewsModified: []difftypes.ViewDiff{
		{ViewName: "recent", Changes: make(map[string]string), FeatureChanges: []schemaext.ChangeRecord{security}},
	}}

	got := collectMismatches(diff)

	c.Assert(got, qt.HasLen, 1)
	c.Assert(got[0].Message, qt.Equals, "view mismatch recent: ptah.run/clickhouse/view-security-change SQL SECURITY NONE -> SQL SECURITY INVOKER")
	c.Assert(got[0].Changes, qt.DeepEquals, map[string]string{"ptah.run/clickhouse/view-security-change": "SQL SECURITY NONE -> SQL SECURITY INVOKER"})
}

// describedChange is an owner change that says what changed.
type describedChange struct{}

func (*describedChange) Kind() schemaext.Kind               { return "example.org/described" }
func (*describedChange) CloneChange() schemaext.ChangeValue { return &describedChange{} }
func (*describedChange) String() string                     { return "EVERY 1 HOUR -> EVERY 2 HOUR" }

// effectChange is an owner change that says why it matters.
type effectChange struct{}

func (*effectChange) Kind() schemaext.Kind               { return "example.org/effect" }
func (*effectChange) CloneChange() schemaext.ChangeValue { return &effectChange{} }
func (*effectChange) Effect() schemaext.Effect {
	return schemaext.Effect{Impact: schemaext.Behavioral, Reason: "changes who may read the rows"}
}

// silentChange is an owner change that says nothing about itself.
type silentChange struct{}

func (*silentChange) Kind() schemaext.Kind               { return "example.org/silent" }
func (*silentChange) CloneChange() schemaext.ChangeValue { return &silentChange{} }

func exampleSubject(kind, schema, parent, name string) objectidentity.ID {
	part := func(source string) objectidentity.Part {
		return objectidentity.Part{Source: source, Normalized: source}
	}
	return objectidentity.ID{Kind: objectidentity.Kind(kind), Schema: part(schema), Parent: part(parent), Name: part(name)}
}

// TestCollectMismatches_ReportsEveryOwnerChange pins the row each owner change
// gets, whichever owner made it, standalone or on a table: its subject with the
// owner's kind, and what changed as the owner describes it. Before, a diff
// holding only owner changes reported "schema differs" and nothing more.
func TestCollectMismatches_ReportsEveryOwnerChange(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{
		FeatureChanges: []schemaext.ChangeRecord{
			{Subject: exampleSubject("example.org/schedule", "app", "", "hourly"), Value: &describedChange{}},
			{Subject: exampleSubject("example.org/policy", "app", "users", "tenant"), Value: &effectChange{}},
		},
		TablesModified: []difftypes.TableDiff{{TableName: "app.readings", FeatureChanges: []schemaext.ChangeRecord{
			{Subject: exampleSubject("example.org/setting", "app", "readings", "ttl"), Value: &silentChange{}},
		}}},
	}

	got := collectMismatches(diff)

	c.Assert(got, qt.DeepEquals, []Mismatch{
		{Kind: "feature_mismatch", Object: "example.org/setting app.readings.ttl", Table: "app.readings",
			Changes: map[string]string{"example.org/silent": "changed"},
			Message: "feature mismatch example.org/setting app.readings.ttl: example.org/silent changed"},
		{Kind: "feature_mismatch", Object: "example.org/policy app.users.tenant",
			Changes: map[string]string{"example.org/effect": "changes who may read the rows"},
			Message: "feature mismatch example.org/policy app.users.tenant: example.org/effect changes who may read the rows"},
		{Kind: "feature_mismatch", Object: "example.org/schedule app.hourly",
			Changes: map[string]string{"example.org/described": "EVERY 1 HOUR -> EVERY 2 HOUR"},
			Message: "feature mismatch example.org/schedule app.hourly: example.org/described EVERY 1 HOUR -> EVERY 2 HOUR"},
	})
}

func TestCollectMismatchesReportsRangeChanges(t *testing.T) {
	for _, test := range []struct {
		name  string
		value *pgtype.RangeChange
	}{
		{"addition", &pgtype.RangeChange{After: &pgtype.DesiredRange{Subtype: "numeric"}}},
		{"removal", &pgtype.RangeChange{Before: &pgtype.ObservedRange{Subtype: "numeric"}}},
		{"replacement", &pgtype.RangeChange{Before: &pgtype.ObservedRange{Subtype: "numeric"}, After: &pgtype.DesiredRange{Subtype: "int8"}, Differs: []string{pgtype.DiffSubtype}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			ref := pgtype.Ref(pgtype.RangeKind, "app", "span")
			got := collectMismatches(&difftypes.SchemaDiff{FeatureChanges: []schemaext.ChangeRecord{{Subject: ref, Value: test.value}}})
			c.Assert(got, qt.HasLen, 1)
			c.Assert(got[0].Kind, qt.Equals, "feature_mismatch")
			c.Assert(got[0].Object, qt.Equals, ref.String())
			c.Assert(got[0].Changes[string(pgtype.RangeChangeKind)], qt.Not(qt.Equals), "")
		})
	}
}

// New fields need either a finding or an explicit place among the
// inputs to planning and diagnostics that carry no change of their own.
func TestMismatchFieldCoverage(t *testing.T) {
	for _, tc := range []struct {
		typ              reflect.Type
		changes, context string
	}{
		{reflect.TypeFor[difftypes.SchemaDiff](), `FullText DefinedTypes Dictionaries Renames FeatureChanges SchemasAdded SchemasRemoved RemovalsBlocked SchemasModified
TablesAdded TablesRemoved TablesModified EnumsAdded EnumsRemoved EnumsModified
IndexesAdded IndexesRemoved IndexVisibilityChanged IndexesRenamed
IndexCommentsChanged FunctionsAdded FunctionsRemoved ProceduresRemoved
FunctionsModified SequencesAdded SequencesRemoved SequencesModified ViewsAdded
ViewsRemoved ViewsModified MaterializedViewsAdded MaterializedViewsRemoved
MaterializedViewsModified TriggersAdded TriggersRemoved TriggersModified
RLSPoliciesAdded RLSPoliciesRemoved RLSPoliciesModified ObjectCommentsChanged
RLSEnabledTablesAdded RLSEnabledTablesRemoved RLSForceChanged RolesAdded RolesRemoved
RolesModified RoleMembershipsAdded RoleMembershipsModified RoleMembershipsRemoved
GrantsAdded GrantsRemoved GrantOptionsAdded GrantOptionsRevoked DeniesAdded
DeniesRemoved ConstraintsAdded ConstraintsRemoved ConstraintCommentsChanged
ConstraintsValidated ConstraintsDisabled`, `RenamesAfterChanges TablePreparation SkippedFeatures UnmanagedOwnerPrivileges
UnmanagedFeatures UnvalidatedTarget UndecidedExpressions IdentifierSemantics
NameFolding RemovedTableNeeds RemovedColumnNeeds ConstraintBackedIndexRemovals
RLSPolicyIdentityConflicts DeclaredUserTypes DeclaredTables DeclaredSchemas
HeldSchemas DeclaredViewLikes DeclaredForeignKeys DeclaredConstraintHosts
ObservedConstraintHosts DeclaredTableDependencies DeclaredFunctions DeclaredIndexes
DeclaredTriggers RoutinesKept CurrentNotDescribed CurrentOutOfScope CurrentTablesOutOfScope CurrentViewParts
CurrentCreationPrivileges CurrentRemovalBlockers CurrentDatabasePath CurrentGrants
CurrentPartialRevokes CurrentRoutinePrivileges Features UnmanagedRoleMemberships
InvalidIndexesReplaced KeptTablesDeclared UnmanagedDenies GrantsDeniesTake
GrantsReplaced DeniesReplaced ConnectedRole ConnectedRoleSuperuser RolesNotInherited
CurrentOwners RebuiltTypeColumns ConnectedAccount ForeignKeysRemovedWithTables
Matched FeatureCounts`},
		{reflect.TypeFor[difftypes.FullTextChanges](), "CatalogsAdded CatalogsRemoved IndexesAdded IndexesRemoved", ""},
		{reflect.TypeFor[difftypes.TableDiff](), `ColumnsAdded ColumnsRemoved ColumnsModified
 ProjectionsAdded ProjectionsRemoved AssumptionsAdded AssumptionsRemoved CommentChange CollationChange FeatureChanges`, `TableName UndoesAddedColumns Desired Current ColumnKeyNames ServerNamedChecks CheckNameHolders`},
	} {
		t.Run(tc.typ.Name(), func(t *testing.T) {
			c := qt.New(t)
			var fields []string
			for field := range tc.typ.Fields() {
				fields = append(fields, field.Name)
			}
			c.Assert(fields, qt.ContentEquals, strings.Fields(tc.changes+" "+tc.context))
		})
	}
}

func TestMismatchCommentsAlongsideOtherChanges(t *testing.T) {
	c := qt.New(t)
	change := &difftypes.CommentChange{Current: "old", Desired: "new"}
	diff := &difftypes.SchemaDiff{
		TablesModified: []difftypes.TableDiff{{TableName: "items", CommentChange: change,
			ColumnsModified: []difftypes.ColumnDiff{{ColumnName: "id", CommentChange: change}},
			CollationChange: &difftypes.CollationChange{Current: "x", Desired: "y"}}},
		IndexCommentsChanged:      []difftypes.IndexCommentChange{{TableName: "items", Name: "idx", Current: "old", Desired: "new"}},
		ConstraintCommentsChanged: []difftypes.ConstraintCommentChange{{TableName: "items", Name: "ck", Current: "old", Desired: "new"}},
		ObjectCommentsChanged:     []difftypes.ObjectCommentChange{{Name: "list", Kind: difftypes.CommentedView, Current: "old", Desired: "new"}},
		IndexVisibilityChanged:    []difftypes.IndexVisibilityChange{{TableName: "items", Name: "idx", Invisible: true}},
		SchemasRemoved:            []string{"extra"},
	}
	rows := collectMismatches(diff)
	c.Assert(rows, qt.HasLen, 8)
	var messages []string
	for _, row := range rows {
		messages = append(messages, row.Message)
	}
	c.Assert(strings.Count(strings.Join(messages, "\n"), `"old" -> "new"`), qt.Equals, 5)
	c.Assert(strings.Join(messages, "\n"), qt.Contains, "items.id")
	c.Assert(strings.Join(messages, "\n"), qt.Contains, "items.idx")
	c.Assert(strings.Join(messages, "\n"), qt.Contains, "items.ck")
	c.Assert(strings.Join(messages, "\n"), qt.Contains, "extra schema extra")
}

func TestMismatchDialectObjects(t *testing.T) {
	c := qt.New(t)
	typeName := func(name string) schemaext.SQLServerType { return schemaext.SQLServerType{Schema: "dbo", Name: name} }
	dictionary := func(name string) schemaext.Dictionary {
		return schemaext.Dictionary{Schema: "db", Name: name, Source: "private value"}
	}
	diff := &difftypes.SchemaDiff{
		DefinedTypes: []difftypes.DefinedTypeChange{{After: typeName("new")}, {Before: typeName("old")}, {Before: typeName("code"), After: typeName("code")}},
		Dictionaries: []difftypes.DictionaryChange{{After: dictionary("new")}, {Before: dictionary("old")}, {Before: dictionary("geo"), After: dictionary("geo")}},
		FullText: &difftypes.FullTextChanges{
			CatalogsAdded:   []schemaext.FullTextCatalog{{Name: "search"}},
			CatalogsRemoved: []schemaext.FullTextCatalog{{Name: "legacy"}},
			IndexesAdded:    []schemaext.FullTextIndex{{Schema: "dbo", Table: "docs"}},
			IndexesRemoved:  []schemaext.FullTextIndex{{Schema: "dbo", Table: "archive"}},
		},
		TablesModified: []difftypes.TableDiff{{TableName: "db.log",
			ProjectionsAdded:   []schemaext.TableProjection{{Name: "recent"}},
			ProjectionsRemoved: []schemaext.TableProjection{{Name: "hot"}},
			AssumptionsAdded:   []schemaext.TableAssumption{{Name: "sorted"}, {Name: "positive"}},
			AssumptionsRemoved: []schemaext.TableAssumption{{Name: "positive"}, {Name: "small"}},
		}},
	}
	c.Assert(collectMismatches(diff), qt.DeepEquals, []Mismatch{
		{Kind: "extra_projection", Table: "db.log", Object: "db.log.hot", Message: "extra projection db.log.hot"},
		{Kind: "missing_projection", Table: "db.log", Object: "db.log.recent", Message: "missing projection db.log.recent"},
		{Kind: "missing_assumption", Table: "db.log", Object: "db.log.positive", Message: "missing ASSUME constraint db.log.positive"},
		{Kind: "extra_assumption", Table: "db.log", Object: "db.log.positive", Message: "extra ASSUME constraint db.log.positive"},
		{Kind: "extra_assumption", Table: "db.log", Object: "db.log.small", Message: "extra ASSUME constraint db.log.small"},
		{Kind: "missing_assumption", Table: "db.log", Object: "db.log.sorted", Message: "missing ASSUME constraint db.log.sorted"},
		{Kind: "extra_fulltext_index", Table: "dbo.archive", Object: "dbo.archive", Message: "extra full-text index on dbo.archive"},
		{Kind: "missing_fulltext_index", Table: "dbo.docs", Object: "dbo.docs", Message: "missing full-text index on dbo.docs"},
		{Kind: "extra_fulltext_catalog", Object: "legacy", Message: "extra full-text catalog legacy"},
		{Kind: "missing_fulltext_catalog", Object: "search", Message: "missing full-text catalog search"},
		{Kind: "dictionary_mismatch", Object: "db.geo", Message: "dictionary mismatch db.geo"},
		{Kind: "missing_dictionary", Object: "db.new", Message: "missing dictionary db.new"},
		{Kind: "extra_dictionary", Object: "db.old", Message: "extra dictionary db.old"},
		{Kind: "defined_type_mismatch", Object: "dbo.code", Message: "defined type mismatch dbo.code"},
		{Kind: "missing_defined_type", Object: "dbo.new", Message: "missing defined type dbo.new"},
		{Kind: "extra_defined_type", Object: "dbo.old", Message: "extra defined type dbo.old"},
	})
}
