package providerhost

import (
	"fmt"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/schemaext"
	"ptah.run/internal/readscope"
	"ptah.run/internal/reservedstorage"
	"ptah.run/internal/unreadkinds"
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
//     does not model. A subject at a name the read reserves for the
//     provider's own storage is not a part. The contract asks for an
//     unrepresentable record there on every native kind the reservation
//     conflicts with, as the YDB provider records its history tables and its
//     lock node on each of its kinds. The record describes that storage, which
//     the replay itself created and which no schema file declares, so
//     refusing it would refuse every checkpoint of such an engine.
//     [reservedstorage.WithoutSubjects] selects those records, as it does
//     where the read becomes the schema a checkpoint renders;
//   - a table the provider found and does not describe
//     ([catalog.Database.UnreadTables]);
//   - a not-described record the provider sent, unless its reason is
//     outside-scope, which the selection the read was given decides, it is
//     one [unreadkinds.Kept] keeps, or it names a common kind already named
//     above. A record says the provider left the object out of the read, as
//     not inspected, as one it cannot read (unsupported) or as one whose
//     reference it could not resolve, and each of those would leave the
//     object out of the file. A kept record says the provider cannot read
//     the kind on this kind of engine at all (unsupported, derived from the
//     target), not that this database holds such an object: the Spanner
//     provider records every change stream so on every read. Refusing it
//     would refuse every snapshot of the engine, so it stays a not-described
//     record of the read, and the checkpoint reports it. A not-inspected or
//     unresolved record says the provider did not look at a kind this engine
//     can hold, whatever its provenance, and an unsupported one observed in
//     this database, or with a provenance the host cannot place, says the
//     database may hold such an object; each is refused.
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
	subjects, err := reservedstorage.WithoutSubjects(result.FeatureCoverage, result.ReservedNames)
	if err != nil {
		return err
	}
	for _, record := range subjects.SubjectRecords() {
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
		reason := coverage.Reason(record.GetReason())
		if reason == coverage.OutsideScope ||
			unreadkinds.Kept(coverage.Object{Kind: kind, Reason: reason, Provenance: coverage.Provenance(record.GetProvenance())}) ||
			(record.GetName() == "" && named[kind]) {
			continue
		}
		part := "the " + string(kind) + " objects"
		if record.GetName() != "" {
			part = "the " + string(kind) + " " + record.GetName()
		}
		parts = append(parts, readscope.UnreadPart{Part: part, Reason: notDescribedReason(reason)})
	}
	return readscope.SnapshotIncomplete(engine, parts)
}

// notDescribedReason gives the words a snapshot refusal says for a
// not-described record with reason. The SDK lets a read give not-inspected,
// unsupported and unresolved besides outside-scope; any other reason is
// refused in the same general words, so a record the host does not know
// still stops a snapshot.
func notDescribedReason(reason coverage.Reason) string {
	switch reason {
	case coverage.NotInspected:
		return "the provider did not inspect it"
	case coverage.Unsupported:
		return "the provider cannot read it"
	case coverage.Unresolved:
		return "the provider could not resolve what it depends on"
	default:
		return "the provider did not describe it"
	}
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
