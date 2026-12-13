package providerhost

// White-box testing required: snapshotRefusal decides on wire records that no
// fixture provider sends through the public inspection path. The constraints
// fixture sends one not-described record, unsupported, and
// TestProviderNotDescribedKindSnapshotRead_HappyPath and
// TestProviderObservedNotDescribedKindSnapshotRead_FailurePath drive it
// through that path with each provenance; a table the provider does not
// describe is reached there too, by
// TestProviderUnreadTablesSnapshotRead_FailurePath. The not-inspected and
// unresolved records, the unrepresentable common kind and the unrepresentable
// subject are reached only here.

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/internal/readscope"
	protocol "ptah.run/provider-sdk/protocol/experimental"
)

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
// not-described record it sent for any reason but outside-scope. A whole-kind
// record for a common kind whose coverage already names it is named once.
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
			name:   "records the provider cannot read or could not resolve",
			result: &catalog.Database{},
			snapshot: &protocol.Schema{NotDescribed: []*protocol.SchemaCoverageLimit{
				{Kind: "sequence", Name: "s", Reason: string(coverage.Unsupported), Provenance: string(coverage.Observed)},
				{Kind: "view", Name: "v", Reason: string(coverage.Unresolved), Provenance: string(coverage.Observed)},
			}},
			wantErr: `ydb: a snapshot of the database would leave out what the read could not establish: ` +
				`the sequence s \(the provider cannot read it\) and the view v \(the provider could not resolve what it depends on\)`,
		},
		{
			name:   "a kind observed in the database beside one derived from the target",
			result: &catalog.Database{},
			snapshot: &protocol.Schema{NotDescribed: []*protocol.SchemaCoverageLimit{
				{Kind: "change_stream", Reason: string(coverage.Unsupported), Provenance: string(coverage.DerivedFromTarget)},
				{Kind: "sequence", Reason: string(coverage.Unsupported), Provenance: string(coverage.Observed)},
			}},
			wantErr: `ydb: a snapshot of the database would leave out what the read could not establish: ` +
				`the sequence objects \(the provider cannot read it\)`,
		},
		{
			name:   "a record whose provenance the host cannot place",
			result: &catalog.Database{},
			snapshot: &protocol.Schema{NotDescribed: []*protocol.SchemaCoverageLimit{
				{Kind: "sequence", Name: "s", Reason: string(coverage.NotInspected), Provenance: string(coverage.Unavailable)},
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

// A read written as a snapshot passes a not-described record derived from the
// target, whatever its reason: it says the engine can hold such objects, not
// that the database holds one. The Spanner provider sends the first row on
// every read.
func TestSnapshotRefusalKeepsARecordDerivedFromTheTarget_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		record *protocol.SchemaCoverageLimit
	}{
		{name: "a kind the provider cannot read",
			record: &protocol.SchemaCoverageLimit{Kind: "change_stream", Reason: string(coverage.Unsupported), Provenance: string(coverage.DerivedFromTarget)}},
		{name: "a kind the provider did not inspect",
			record: &protocol.SchemaCoverageLimit{Kind: "sequence", Reason: string(coverage.NotInspected), Provenance: string(coverage.DerivedFromTarget)}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := snapshotRefusal("spanner", &catalog.Database{}, &protocol.Schema{NotDescribed: []*protocol.SchemaCoverageLimit{test.record}})

			c.Assert(err, qt.IsNil)
		})
	}
}
