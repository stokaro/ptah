package providerhost

import (
	"fmt"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/schemaext"
	"ptah.run/internal/readscope"
	protocol "ptah.run/provider-sdk/protocol/experimental"
)

// snapshotRefusal returns the error a read marked [readscope.Snapshot] gives
// when the provider reported a part of the database that the read does not
// describe, naming each part with the provider's reason, or nil when it
// reported none. A checkpoint writes the read out as the schema its replay
// built, so a part left out of the read would be left out of the file.
//
// The parts, each of which the provider contract carries, so the host decides
// without asking the provider whether the read is a snapshot:
//   - a common kind whose coverage the provider reported as uninspected or
//     unrepresentable, as the YDB provider reports the roles and their
//     memberships of a server that refuses to list its principals;
//   - a subject whose coverage the provider reported as uninspected or
//     unrepresentable, as the ClickHouse reader refuses a view storage Ptah
//     does not model;
//   - a table the provider found and does not describe
//     ([catalog.Database.UnreadTables]);
//   - a not-described record the provider sent with the reason not-inspected,
//     unless it names a common kind already named above.
//
// A common kind with no coverage row is not a part: an engine without object
// owners or role memberships sends none, and the read records such a kind as
// not described only so that a comparison plans nothing for it
// ([recordCommonCoverage]). Neither is a kind-wide claim outside the
// session's database, which the host records for every kind, because one
// session establishes nothing about another database.
func snapshotRefusal(engine string, result *catalog.Database, snapshot *protocol.Schema) error {
	var parts []readscope.UnreadPart
	named := make(map[coverage.Kind]bool)
	for _, entry := range snapshot.GetCommonObjects().GetCoverage() {
		kind, recorded := commonCoverageKinds[entry.GetKind()]
		if !recorded || !unestablished(entry.GetKnowledge().GetState()) {
			continue
		}
		named[kind] = true
		parts = append(parts, readscope.UnreadPart{Part: "the " + strings.ReplaceAll(string(kind), "_", " ") + " objects",
			Reason: providerReason(entry.GetKnowledge().GetReason())})
	}
	for _, record := range result.FeatureCoverage.SubjectRecords() {
		if record.Knowledge.State != schemaext.Uninspected && record.Knowledge.State != schemaext.Unrepresentable {
			continue
		}
		parts = append(parts, readscope.UnreadPart{Part: fmt.Sprintf("the %s of %s", record.Kind, record.Subject),
			Reason: providerReason(record.Knowledge.Reason)})
	}
	for _, table := range result.UnreadTables {
		parts = append(parts, readscope.UnreadPart{Part: "the " + table.Identity.String(), Reason: providerReason(table.Reason)})
	}
	for _, record := range snapshot.GetNotDescribed() {
		kind := coverage.Kind(record.GetKind())
		if coverage.Reason(record.GetReason()) != coverage.NotInspected || (record.GetName() == "" && named[kind]) {
			continue
		}
		part := "the " + string(kind) + " objects"
		if record.GetName() != "" {
			part = "the " + string(kind) + " " + record.GetName()
		}
		parts = append(parts, readscope.UnreadPart{Part: part, Reason: "the provider did not inspect it"})
	}
	return readscope.SnapshotIncomplete(engine, parts)
}

// unestablished reports whether state leaves a common kind out of a read.
func unestablished(state protocol.ModelKnowledge_State) bool {
	return state == protocol.ModelKnowledge_UNINSPECTED || state == protocol.ModelKnowledge_UNREPRESENTABLE
}

// providerReason is reason, or the reason the host gives when the provider
// gave none.
func providerReason(reason string) string {
	if reason == "" {
		return "the provider gave no reason"
	}
	return reason
}
