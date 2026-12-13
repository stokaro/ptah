package providerhost

// White-box testing required: these tests exercise the common-wire adapter independently of a fixture
// engine's object vocabulary. The public inspection path validates the wire
// before this conversion runs.

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"google.golang.org/protobuf/testing/protocmp"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/coverage"
	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/internal/readscope"
	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

func TestCommonAccessPreservesOwnersAndIndependentMemberships(t *testing.T) {
	c := qt.New(t)
	wire := &protocol.ObservedCommonObjects{
		Memberships: []*protocol.RoleMembership{{Group: "system", Member: "outside"}},
		ObjectOwners: []*protocol.ObjectOwner{
			{Object: ref("table", "app", "unknown"), Owner: "outside"},
			{Object: ref("table", "app", "disabled"), Owner: "disabled", OwnerCanLogin: new(false)},
			{Object: ref("table", "app", "enabled"), Owner: "enabled", OwnerCanLogin: new(true)},
		},
	}
	result := &catalog.Database{}
	c.Assert((reader{}).commonObjects(result, wire), qt.IsNil)
	c.Assert(result.RoleMemberships, qt.DeepEquals, []catalog.RoleMembership{{Role: "system", Member: "outside"}})
	c.Assert(result.ObjectOwners, qt.DeepEquals, []catalog.ObjectOwner{
		{Kind: "table", Schema: "app", Name: "unknown", Owner: "outside"},
		{Kind: "table", Schema: "app", Name: "disabled", Owner: "disabled", OwnerCanLogin: new(false)},
		{Kind: "table", Schema: "app", Name: "enabled", Owner: "enabled", OwnerCanLogin: new(true)},
	})
	*wire.ObjectOwners[2].OwnerCanLogin = false
	c.Assert(*result.ObjectOwners[2].OwnerCanLogin, qt.IsTrue)
}

func TestNativeGrantPreservesNamingBindingAndAccessFootprint(t *testing.T) {
	c := qt.New(t)
	description := scopeDescription()
	description.Engines[0].ScopeSelections[1].GrantObjectType = "RESOURCE POOL"
	description.Engines[0].CommonObjects = &protocol.CommonObjectSupport{Kinds: []protocol.CommonObjectSupport_Kind{protocol.CommonObjectSupport_GRANT}}
	description.Features = []string{provider.CommonObjectsFeature}
	description.Engines[0].Features = []string{provider.CommonObjectsFeature}
	selections, err := newScopeSelections(description)
	c.Assert(err, qt.IsNil)
	target := &target{host: &Host{selections: selections, description: description}, engine: description.Engines[0]}
	node := ast.NewGrantPrivilege("app", "RESOURCE POOL", "fast.pool", []string{"SELECT"})
	node.DatabasePath = "/local"
	change, carried, err := target.commonObjectChange(node)
	c.Assert(err, qt.IsNil)
	c.Assert(carried, qt.IsTrue)
	grant := change.GetCommonObject().GetGrant()
	c.Assert(grant.GetTarget(), qt.CmpEquals(protocmp.Transform()), &protocol.Reference{Engine: "example", Kind: "resource pool", Database: "/local", Name: "fast.pool"})
	metadata, err := commonPlanningMetadata(featureplan.Request{Identifiers: selections.selected["example.org/pool"].rules}, []ast.Node{node}, selections)
	c.Assert(err, qt.IsNil)
	c.Assert(metadata, qt.HasLen, 1)
	c.Assert(metadata[0].Effects, qt.HasLen, 2)
	c.Assert(metadata[0].Effects[0].Action, qt.Equals, plangraph.Read)
	c.Assert(metadata[0].Effects[0].Subject.Kind, qt.Equals, objectidentity.Kind("example.org/pool"))
	c.Assert(metadata[0].Effects[0].Subject.Name.Source, qt.Equals, "fast.pool")
	c.Assert(metadata[0].Effects[1].Action, qt.Equals, plangraph.Alter)
	c.Assert(metadata[0].Effects[1].Subject.Kind, qt.Equals, objectidentity.Kind("object_access"))
	c.Assert(metadata[0].Effects[1].Subject.Namespace, qt.DeepEquals, objectidentity.NewParts(scopePart("example.org/pool")))
}

// A grant or revocation on a table reads the table and changes the table's
// access, so it follows the owner of the table lifecycle creating or altering
// the table rather than writing the table a second time. One on a schema or a
// sequence alters the object alone, the footprint a provider reads a
// directory's access list by.
func TestCommonGrantFootprints(t *testing.T) {
	rules := identifier.Semantics{DefaultSchema: "main", TableNames: identifier.ComparisonExact}
	builder := objectidentity.NewBuilder(rules)
	table := builder.TableParts("main", "users")
	access := table
	access.Kind = "access"
	access.Namespace = objectidentity.NewParts(objectidentity.Part{Source: string(table.Kind), Normalized: string(table.Kind)})
	tableEffects := []plangraph.Effect{{Subject: table, Action: plangraph.Read}, {Subject: access, Action: plangraph.Alter}}
	for _, tc := range []struct {
		name string
		node ast.Node
		want []plangraph.Effect
	}{
		{"a grant on a table", ast.NewGrantPrivilege("app", "TABLE", "main.users", []string{"SELECT"}), tableEffects},
		{"a revocation on a table", ast.NewRevokePrivilege("app", "table", "main.users", []string{"SELECT"}), tableEffects},
		{"a grant on a schema", ast.NewGrantPrivilege("app", "SCHEMA", "reports", []string{"USAGE"}), []plangraph.Effect{
			{Subject: builder.SchemaScopedParts(objectidentity.KindSchema, "", "reports"), Action: plangraph.Alter},
		}},
		{"a grant on a sequence", ast.NewGrantPrivilege("app", "SEQUENCE", "main.ids", []string{"USAGE"}), []plangraph.Effect{
			{Subject: builder.SchemaScopedParts(objectidentity.KindSequence, "main", "ids"), Action: plangraph.Alter},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			metadata, err := commonPlanningMetadata(featureplan.Request{Identifiers: rules}, []ast.Node{tc.node}, nil)
			c.Assert(err, qt.IsNil)
			c.Assert(metadata, qt.HasLen, 1)
			c.Assert(metadata[0].Effects, qt.DeepEquals, tc.want)
		})
	}
}

func TestNativeDropAccountsForTheRevokedAccessResource(t *testing.T) {
	c := qt.New(t)
	selections, err := newScopeSelections(scopeDescription())
	c.Assert(err, qt.IsNil)
	node := ast.NewRevokePrivilege("app", "TOPIC", "main.jobs", []string{"SELECT"})
	metadata, err := commonPlanningMetadata(featureplan.Request{Identifiers: selections.selected["example.org/queue"].rules}, []ast.Node{node}, selections)
	c.Assert(err, qt.IsNil)
	common := plangraph.Step[string]{ID: plangraph.StepID{Owner: "ptah.run/host", Name: "revoke"}, Payload: "revoke", Effects: metadata[0].Effects}
	drop := plangraph.Step[string]{ID: plangraph.StepID{Owner: "example.org/provider", Name: "drop"}, Payload: "drop", Effects: []plangraph.Effect{
		{Subject: common.Effects[0].Subject, Action: plangraph.Drop}, common.Effects[1],
	}}
	host := plangraph.Contribution[string]{Owner: "ptah.run/host", Steps: []plangraph.Step[string]{common}}
	owned := plangraph.Contribution[string]{Owner: "example.org/provider", Steps: []plangraph.Step[string]{drop}}
	rewrite := []plangraph.Rewrite{{Sources: []plangraph.StepID{common.ID}, Replacement: drop.ID}}
	result, err := plangraph.ScheduleRewritten(c.Context(), host, rewrite, owned)
	c.Assert(err, qt.IsNil)
	c.Assert(result.Steps, qt.HasLen, 1)
	c.Assert(result.Steps[0].Payload, qt.Equals, "drop")
	owned.Steps[0].Effects = owned.Steps[0].Effects[:1]
	_, err = plangraph.ScheduleRewritten(c.Context(), host, rewrite, owned)
	c.Assert(err, qt.ErrorIs, plangraph.ErrInvalid)
}

func TestCommonAccessRetainsIndependentCoverage(t *testing.T) {
	c := qt.New(t)
	wire := &protocol.ObservedCommonObjects{Coverage: []*protocol.CommonObjectCoverage{
		{Kind: protocol.CommonObjectSupport_ROLE, Knowledge: &protocol.ModelKnowledge{State: protocol.ModelKnowledge_COMPLETE}},
		{Kind: protocol.CommonObjectSupport_ROLE_MEMBERSHIP, Knowledge: &protocol.ModelKnowledge{State: protocol.ModelKnowledge_UNINSPECTED}},
		{Kind: protocol.CommonObjectSupport_OBJECT_OWNER, Knowledge: &protocol.ModelKnowledge{State: protocol.ModelKnowledge_UNINSPECTED}},
	}}
	result := &catalog.Database{}
	c.Assert((reader{}).commonObjects(result, wire), qt.IsNil)
	c.Assert(result.NotDescribed.Describes(coverage.Role), qt.IsTrue)
	c.Assert(result.NotDescribed.Describes(coverage.RoleMembership), qt.IsFalse)
	c.Assert(result.NotDescribed.Describes(coverage.ObjectOwner), qt.IsFalse)
}

func TestCommonAccessRequiresExplicitCoverage(t *testing.T) {
	for _, test := range []struct {
		name  string
		wire  *protocol.ObservedCommonObjects
		known bool
	}{
		{name: "missing common observations"},
		{name: "missing independent coverage", wire: &protocol.ObservedCommonObjects{}},
		{name: "explicit empty catalog", known: true, wire: &protocol.ObservedCommonObjects{Coverage: []*protocol.CommonObjectCoverage{
			{Kind: protocol.CommonObjectSupport_ROLE_MEMBERSHIP, Knowledge: &protocol.ModelKnowledge{State: protocol.ModelKnowledge_COMPLETE}},
			{Kind: protocol.CommonObjectSupport_OBJECT_OWNER, Knowledge: &protocol.ModelKnowledge{State: protocol.ModelKnowledge_COMPLETE}},
		}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			result := &catalog.Database{}
			c.Assert((reader{}).commonObjects(result, test.wire), qt.IsNil)
			c.Assert(result.NotDescribed.Describes(coverage.ObjectOwner), qt.Equals, test.known)
			c.Assert(result.NotDescribed.Describes(coverage.RoleMembership), qt.Equals, test.known)
		})
	}
}

// A read written as a snapshot refuses a common access kind the provider
// reported as uninspected, with the provider's reason, or with the host's
// where the provider gave none.
func TestSnapshotRefusalNamesWhatTheProviderDidNotInspect_FailurePath(t *testing.T) {
	complete := &protocol.ModelKnowledge{State: protocol.ModelKnowledge_COMPLETE}
	tests := []struct {
		name    string
		wire    *protocol.ObservedCommonObjects
		wantErr string
	}{
		{
			name: "principals refused",
			wire: &protocol.ObservedCommonObjects{Coverage: []*protocol.CommonObjectCoverage{
				{Kind: protocol.CommonObjectSupport_ROLE, Knowledge: &protocol.ModelKnowledge{State: protocol.ModelKnowledge_UNINSPECTED,
					Reason: "The server refused to report its users, groups and memberships"}},
				{Kind: protocol.CommonObjectSupport_ROLE_MEMBERSHIP, Knowledge: complete},
				{Kind: protocol.CommonObjectSupport_OBJECT_OWNER, Knowledge: complete},
			}},
			wantErr: `ydb: a snapshot of the database would leave out what the read could not establish: ` +
				`the role objects \(The server refused to report its users, groups and memberships\)`,
		},
		{
			name: "grants the provider cannot represent",
			wire: &protocol.ObservedCommonObjects{Coverage: []*protocol.CommonObjectCoverage{
				{Kind: protocol.CommonObjectSupport_GRANT, Knowledge: &protocol.ModelKnowledge{State: protocol.ModelKnowledge_UNREPRESENTABLE,
					Reason: "a grant names a privilege the protocol has no word for"}},
				{Kind: protocol.CommonObjectSupport_ROLE_MEMBERSHIP, Knowledge: complete},
				{Kind: protocol.CommonObjectSupport_OBJECT_OWNER, Knowledge: complete},
			}},
			wantErr: `ydb: a snapshot of the database would leave out what the read could not establish: ` +
				`the grant objects \(a grant names a privilege the protocol has no word for\)`,
		},
		{
			name: "no reason given",
			wire: &protocol.ObservedCommonObjects{Coverage: []*protocol.CommonObjectCoverage{
				{Kind: protocol.CommonObjectSupport_GRANT, Knowledge: &protocol.ModelKnowledge{State: protocol.ModelKnowledge_UNINSPECTED}},
				{Kind: protocol.CommonObjectSupport_ROLE_MEMBERSHIP, Knowledge: complete},
				{Kind: protocol.CommonObjectSupport_OBJECT_OWNER, Knowledge: complete},
			}},
			wantErr: `ydb: a snapshot of the database would leave out what the read could not establish: ` +
				`the grant objects \(the provider gave no reason\)`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			result := &catalog.Database{}
			c.Assert((reader{}).commonObjects(result, test.wire), qt.IsNil)

			err := snapshotRefusal("ydb", result, &protocol.Schema{CommonObjects: test.wire})

			c.Assert(err, qt.ErrorIs, readscope.ErrSnapshotIncomplete)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

// A read written as a snapshot refuses a subject the provider reported as
// uninspected, such as a table whose changefeeds it could not read, with the
// provider's reason, and passes a subject it reported as complete.
func TestSnapshotRefusalNamesASubjectTheProviderDidNotInspect_FailurePath(t *testing.T) {
	c := qt.New(t)
	model := schemaext.CodecIdentity{Owner: "example.org/fixture", Kind: platformHeaderKind,
		Representation: schemaext.Observed, Version: 1, Definition: "sha256:fixture"}
	table := func(name string) objectidentity.ID {
		return objectidentity.ID{Kind: objectidentity.KindTable,
			Schema: objectidentity.Part{Source: "app", Normalized: "app"}, Name: objectidentity.Part{Source: name, Normalized: name}}
	}
	known, err := schemaext.NewCoverage(schemaext.Observed, []schemaext.KindCoverage{{Model: model,
		Knowledge: schemaext.GlobalKnowledge(schemaext.Knowledge{State: schemaext.Complete})}}, []schemaext.SubjectCoverage{
		{Kind: platformHeaderKind, Subject: table("readable"), Knowledge: schemaext.Knowledge{State: schemaext.Complete}},
		{Kind: platformHeaderKind, Subject: table("unreadable"),
			Knowledge: schemaext.Knowledge{State: schemaext.Uninspected, Reason: "the changefeeds could not be described"}},
	})
	c.Assert(err, qt.IsNil)

	err = snapshotRefusal("ydb", &catalog.Database{FeatureCoverage: known}, &protocol.Schema{})

	c.Assert(err, qt.ErrorIs, readscope.ErrSnapshotIncomplete)
	c.Assert(err, qt.ErrorMatches, `ydb: a snapshot of the database would leave out what the read could not establish: `+
		`the example.org/fixture/table-changefeeds of table app.unreadable \(the changefeeds could not be described\)`)
}

// A read written as a snapshot refuses what the provider found and does not
// describe: a subject it cannot represent, a table it did not describe, and a
// not-described record it sent as not inspected. A whole-kind record for a
// common kind whose coverage already names it is named once.
func TestSnapshotRefusalNamesWhatTheReadDoesNotDescribe_FailurePath(t *testing.T) {
	setup := qt.New(t)
	model := schemaext.CodecIdentity{Owner: "example.org/fixture", Kind: platformHeaderKind,
		Representation: schemaext.Observed, Version: 1, Definition: "sha256:fixture"}
	table := func(name string) objectidentity.ID {
		return objectidentity.ID{Kind: objectidentity.KindTable,
			Schema: objectidentity.Part{Source: "app", Normalized: "app"}, Name: objectidentity.Part{Source: name, Normalized: name}}
	}
	unrepresentable, err := schemaext.NewCoverage(schemaext.Observed, []schemaext.KindCoverage{{Model: model,
		Knowledge: schemaext.GlobalKnowledge(schemaext.Knowledge{State: schemaext.Complete})}}, []schemaext.SubjectCoverage{
		{Kind: platformHeaderKind, Subject: table("feeds"),
			Knowledge: schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: "a changefeed format Ptah does not model"}},
	})
	setup.Assert(err, qt.IsNil)
	refusedRoles := &protocol.ObservedCommonObjects{Coverage: []*protocol.CommonObjectCoverage{
		{Kind: protocol.CommonObjectSupport_ROLE, Knowledge: &protocol.ModelKnowledge{State: protocol.ModelKnowledge_UNINSPECTED,
			Reason: "The server refused to report its users, groups and memberships"}},
	}}
	tests := []struct {
		name     string
		result   *catalog.Database
		snapshot *protocol.Schema
		wantErr  string
	}{
		{
			name:     "a subject the provider cannot represent",
			result:   &catalog.Database{FeatureCoverage: unrepresentable},
			snapshot: &protocol.Schema{},
			wantErr: `ydb: a snapshot of the database would leave out what the read could not establish: ` +
				`the example.org/fixture/table-changefeeds of table app.feeds \(a changefeed format Ptah does not model\)`,
		},
		{
			name:     "a table the provider did not describe",
			result:   &catalog.Database{UnreadTables: []catalog.UnreadTable{{Identity: table("replica"), Reason: "no replication writes it"}}},
			snapshot: &protocol.Schema{},
			wantErr: `ydb: a snapshot of the database would leave out what the read could not establish: ` +
				`the table app.replica \(no replication writes it\)`,
		},
		{
			name:   "a record the provider sent as not inspected",
			result: &catalog.Database{},
			snapshot: &protocol.Schema{NotDescribed: []*protocol.SchemaCoverageLimit{
				{Kind: "sequence", Name: "s", Reason: string(coverage.NotInspected), Provenance: string(coverage.Observed)},
				{Kind: "sequence", Name: "t", Reason: string(coverage.OutsideScope), Provenance: string(coverage.Configured)},
			}},
			wantErr: `ydb: a snapshot of the database would leave out what the read could not establish: ` +
				`the sequence s \(the provider did not inspect it\)`,
		},
		{
			name:   "a whole-kind record for a kind its coverage names",
			result: &catalog.Database{},
			snapshot: &protocol.Schema{CommonObjects: refusedRoles, NotDescribed: []*protocol.SchemaCoverageLimit{
				{Kind: string(coverage.Role), Reason: string(coverage.NotInspected), Provenance: string(coverage.Observed)},
			}},
			wantErr: `ydb: a snapshot of the database would leave out what the read could not establish: ` +
				`the role objects \(The server refused to report its users, groups and memberships\)`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := snapshotRefusal("ydb", test.result, test.snapshot)

			c.Assert(err, qt.ErrorIs, readscope.ErrSnapshotIncomplete)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

// A read whose access kinds are complete passes as a snapshot, and so does one
// from an engine that sends no coverage row for owners and memberships, which
// the read records as not described so that a comparison plans nothing for
// them.
func TestSnapshotRefusalKeepsACompleteRead_HappyPath(t *testing.T) {
	complete := &protocol.ModelKnowledge{State: protocol.ModelKnowledge_COMPLETE}
	tests := []struct {
		name string
		wire *protocol.ObservedCommonObjects
	}{
		{name: "complete access kinds", wire: &protocol.ObservedCommonObjects{Coverage: []*protocol.CommonObjectCoverage{
			{Kind: protocol.CommonObjectSupport_ROLE, Knowledge: complete},
			{Kind: protocol.CommonObjectSupport_ROLE_MEMBERSHIP, Knowledge: complete},
			{Kind: protocol.CommonObjectSupport_OBJECT_OWNER, Knowledge: complete},
		}}},
		{name: "no access coverage rows", wire: &protocol.ObservedCommonObjects{}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			result := &catalog.Database{}
			c.Assert((reader{}).commonObjects(result, test.wire), qt.IsNil)

			c.Assert(snapshotRefusal("ydb", result, &protocol.Schema{CommonObjects: test.wire}), qt.IsNil)
		})
	}
}

func TestCommonOwnerRefusesLostCoordinates(t *testing.T) {
	for _, test := range []struct {
		name   string
		object *protocol.Reference
	}{
		{name: "foreign database", object: &protocol.Reference{Kind: "table", Name: "items", Database: "/foreign"}},
		{name: "catalog", object: &protocol.Reference{Kind: "table", Name: "items", Catalog: "other"}},
		{name: "child path", object: &protocol.Reference{Kind: "column", Name: "items", Path: []string{"parent"}}},
		{name: "overload", object: &protocol.Reference{Kind: "function", Name: "items", Overload: []string{"text"}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			r := reader{session: &session{remote: &protocol.Session{Database: "/local"}}}
			wire := &protocol.ObservedCommonObjects{ObjectOwners: []*protocol.ObjectOwner{{Object: test.object, Owner: "app"}}}
			result := &catalog.Database{}
			err := r.commonObjects(result, wire)
			c.Assert(err, qt.ErrorMatches, ".*object ownership.*")
			c.Assert(result.ObjectOwners, qt.HasLen, 0)
		})
	}
}

func TestCommonOwnerAcceptsExactSessionCoordinates(t *testing.T) {
	for _, database := range []string{"", "/local"} {
		t.Run(database, func(t *testing.T) {
			c := qt.New(t)
			r := reader{session: &session{remote: &protocol.Session{Database: "/local"}}}
			wire := &protocol.ObservedCommonObjects{ObjectOwners: []*protocol.ObjectOwner{{Object: &protocol.Reference{Kind: "table", Name: "items", Database: database}, Owner: "app"}}}
			result := &catalog.Database{}
			c.Assert(r.commonObjects(result, wire), qt.IsNil)
			c.Assert(result.ObjectOwners, qt.HasLen, 1)
		})
	}
}
