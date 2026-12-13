package providerhost

import (
	"fmt"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/internal/readscope"
	protocol "ptah.run/provider-sdk/protocol/experimental"
)

// snapshotRefusal returns the error a read marked [readscope.Snapshot] gives
// when the provider reported a part of the database as not inspected, naming
// each part with the provider's reason, or nil when it reported none.
//
// A part is a common kind whose coverage the provider reported as
// uninspected, as the YDB provider reports the roles and their memberships of
// a server that refuses to list its principals, and a subject whose coverage
// the provider reported as uninspected. The provider contract carries both,
// so the host decides without asking the provider whether the read is a
// snapshot. A common kind with no coverage row is not a part: an engine
// without object owners or role memberships sends none, and the read records
// such a kind as not described only so that a comparison plans nothing for
// it ([recordCommonCoverage]). Neither is a kind-wide claim outside the
// session's database, which the host records for every kind, because one
// session establishes nothing about another database.
func snapshotRefusal(engine string, result *catalog.Database, snapshot *protocol.Schema) error {
	var parts []readscope.UnreadPart
	for _, entry := range snapshot.GetCommonObjects().GetCoverage() {
		kind, recorded := commonCoverageKinds[entry.GetKind()]
		if !recorded || entry.GetKnowledge().GetState() != protocol.ModelKnowledge_UNINSPECTED {
			continue
		}
		parts = append(parts, readscope.UnreadPart{Part: "the " + strings.ReplaceAll(string(kind), "_", " ") + " objects",
			Reason: providerReason(entry.GetKnowledge().GetReason())})
	}
	for _, record := range result.FeatureCoverage.SubjectRecords() {
		if record.Knowledge.State != schemaext.Uninspected {
			continue
		}
		parts = append(parts, readscope.UnreadPart{Part: fmt.Sprintf("the %s of %s", record.Kind, record.Subject),
			Reason: providerReason(record.Knowledge.Reason)})
	}
	return readscope.SnapshotIncomplete(engine, parts)
}

// providerReason is reason, or the reason the host gives when the provider
// gave none.
func providerReason(reason string) string {
	if reason == "" {
		return "the provider gave no reason"
	}
	return reason
}
