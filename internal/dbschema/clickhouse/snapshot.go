package clickhouse

import (
	"context"
	"fmt"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chcollection"
	"ptah.run/dialect/clickhouse/chprofile"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/readscope"
)

// The reasons a read gives for a part it could not inspect. A reason that
// begins with "the account" is a refusal of the connection's user (code 497),
// which a grant lifts; one that begins with "the server has no" is a catalog
// table the server lacks (code 60), which no grant supplies. Measured on 24.10
// and 26.11, a user without SELECT on system.data_skipping_indices or
// system.view_refreshes gets 497 from either, never 60.
const (
	indexesRefusedReason     = "the account may not read system.data_skipping_indices, so the skipping indexes are unknown"
	indexesMissingReason     = "the server has no system.data_skipping_indices table"
	refreshesRefusedReason   = "the account may not read system.view_refreshes, so which views refresh on a schedule is unknown"
	refreshesMissingReason   = "the server has no system.view_refreshes table, so which views refresh on a schedule is unknown"
	rowPoliciesRefusedReason = "the account may not read system.row_policies"
	rowPoliciesLeftOutReason = "the run's selection leaves row policies out"
	accessCatalogRefused     = "the account may not read the access catalog"
)

// unreadPart is a part of the database a read could not establish: what it
// is, why, and the system tables a grant of SELECT on which lets the
// connection's user read it. tables is empty where no grant helps.
type unreadPart struct {
	part, reason string
	tables       []string
}

// described is the part as [readscope.SnapshotIncomplete] names it.
func (p unreadPart) described() readscope.UnreadPart {
	described := readscope.UnreadPart{Part: p.part, Reason: p.reason}
	if len(p.tables) > 0 {
		described.Grant = "SELECT on " + readscope.JoinNames(p.tables)
	}
	return described
}

// snapshotRefusal returns the error a read marked [readscope.Snapshot] gives
// when it reports any part of the database as not inspected, naming each
// part with its reason and the grant that lets the connection's user read
// it, or nil when the read established every part.
//
// One claim is not a part. The table settings default ("only returned tables
// have inspected ClickHouse settings") is about tables the read did not
// return, and every table of the database is returned with a complete claim
// of its own. A selection that leaves row policies out is a part like any
// other: no caller marks such a read as a snapshot, and one that did would
// write a file without the policies.
//
// Measured on 24.10 and 26.11, a user whose grants name only its database may
// read system.tables and system.columns, and gets code 497 from
// system.data_skipping_indices, system.view_refreshes, system.grants,
// system.roles, system.role_grants and system.row_policies (which a grant of
// ALL on the database opens), and on 26.11 from system.resources and
// system.workloads, which 24.10 does not have. Without the refusal a
// checkpoint by such a user exits 0 and leaves out the skipping indexes, the
// refresh schedules, the row policies, the roles and their grants, and the
// workload entities an account with those grants writes.
//
// unmodeled holds the objects the database holds that the read does not
// describe at all ([Reader.recordUnmodeledObjects]), and a part each.
func snapshotRefusal(ctx context.Context, schema *catalog.Database, unmodeled []unreadPart) error {
	gaps := append(snapshotGaps(ctx, schema), unmodeled...)
	parts := make([]readscope.UnreadPart, len(gaps))
	for i, gap := range gaps {
		parts[i] = gap.described()
	}
	return readscope.SnapshotIncomplete("clickhouse", parts)
}

// snapshotGaps returns the parts of schema its read reports as not inspected,
// or as held in a form Ptah does not model, in a fixed order: the feature
// kinds, the subjects, the views whose refresh schedule is unknown, then the
// roles.
//
// A subject is a part when the read could not inspect it, and when the server
// holds it in a form Ptah does not model, such as a materialized view that
// stores its rows with ENGINE = ReplacingMergeTree ORDER BY x: written from
// such a read, the file creates the view with ENGINE = MergeTree ORDER BY
// tuple(), which is not what the replay built. A workload entity the server
// held before the run is not a subject at all: the read leaves it out of the
// snapshot ([readscope.Held]).
func snapshotGaps(ctx context.Context, schema *catalog.Database) []unreadPart {
	var parts []unreadPart
	for _, record := range schema.FeatureCoverage.KindRecords() {
		knowledge := record.Knowledge.Unscoped()
		if knowledge.State != schemaext.Uninspected || record.Model.Kind == chschema.TableKind || serverObject(record.Model.Kind) {
			continue
		}
		if record.Model.Kind == chschema.RowPolicyKind && knowledge.Reason == rowPoliciesRefusedReason &&
			readscope.WithholdAccessCatalog(ctx, coverage.Policy) {
			continue
		}
		parts = append(parts, kindPart(record.Model.Kind, knowledge.Reason))
	}
	var views []string
	refreshReason := ""
	for _, record := range schema.FeatureCoverage.SubjectRecords() {
		state := record.Knowledge.State
		if state != schemaext.Uninspected && state != schemaext.Unrepresentable || serverObject(record.Kind) {
			continue
		}
		if record.Kind == chschema.RefreshKind && state == schemaext.Uninspected {
			views = append(views, record.Subject.Name.Source)
			refreshReason = record.Knowledge.Reason
			continue
		}
		parts = append(parts, unreadPart{part: subjectPart(record), reason: record.Knowledge.Reason})
	}
	if len(views) > 0 {
		parts = append(parts, unreadPart{
			part:   "the refresh schedules of materialized views " + readscope.JoinNames(views),
			reason: refreshReason, tables: grantable(refreshReason, "system.view_refreshes"),
		})
	}
	if record, ok := schema.NotDescribed.Limit(coverage.Role); ok && record.Reason == coverage.NotInspected &&
		!readscope.WithholdAccessCatalog(ctx, coverage.Role, coverage.Grant, coverage.RoleMembership) {
		parts = append(parts, unreadPart{
			part: "the roles, their grants and their memberships", reason: accessCatalogRefused,
			tables: []string{"system.grants", "system.roles", "system.role_grants"},
		})
	}
	return parts
}

// serverObject reports a kind of object that belongs to the server and that a
// replay creates only where its statements may leave the dev database. A
// snapshot then holds the ones the account can list. For an account that cannot
// list them the caller knows whether the history writes one, and refuses that
// history alone ([ptah.run/internal/serverwide.Run.RefuseUnread]). One a
// configuration file defines is no part of what the replay built.
func serverObject(kind schemaext.Kind) bool {
	return kind == chprofile.Kind || kind == chcollection.Kind
}

// subjectPart names the subject record describes.
func subjectPart(record schemaext.SubjectCoverage) string {
	switch record.Kind {
	case chschema.ViewStorageKind:
		return "the storage of materialized view " + record.Subject.Path()
	case chschema.RefreshKind:
		return "the refresh schedule of materialized view " + record.Subject.Path()
	case chschema.ViewSecurityKind:
		return "the security clause of view " + record.Subject.Path()
	case chschema.WorkloadEntityKind:
		return "the workload entity " + record.Subject.Path()
	}
	return fmt.Sprintf("the %s of %s", record.Kind, record.Subject)
}

// unmodeledPart names the object once. The detailed read distinguishes
// CREATE DICTIONARY from a table with ENGINE = Dictionary. Both report the
// same engine in the list of objects, which supplies the fallback reason.
func unmodeledPart(name, engine, reason string) unreadPart {
	if reason == dictionaryReason || (reason == "" && engine == "Dictionary") {
		return unreadPart{part: "the dictionary " + name, reason: dictionaryReason}
	}
	if reason == "" {
		reason = "Ptah does not model the " + engine + " engine"
	}
	return unreadPart{part: "the object " + name, reason: reason}
}

// kindPart is the part a kind-wide claim leaves unknown.
func kindPart(kind schemaext.Kind, reason string) unreadPart {
	switch kind {
	case chschema.IndexKind:
		return unreadPart{part: "the skipping indexes", reason: reason, tables: grantable(reason, "system.data_skipping_indices")}
	case chschema.RowPolicyKind:
		return unreadPart{part: "the row policies", reason: reason, tables: grantable(reason, "system.row_policies")}
	case chschema.WorkloadEntityKind:
		return unreadPart{part: "the workload entities", reason: reason, tables: grantable(reason, "system.resources", "system.workloads")}
	}
	return unreadPart{part: "the " + string(kind) + " objects", reason: reason}
}

// grantable returns tables when reason is a refusal of the account, and nil
// when it is a catalog table the server lacks.
func grantable(reason string, tables ...string) []string {
	if strings.HasPrefix(reason, "the account") {
		return tables
	}
	return nil
}
