package clickhouse

import (
	"fmt"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/readscope"
)

// The reasons a read gives for a part it could not inspect. A reason that
// begins with "the account" is a refusal of the connection's user, which a
// grant lifts; one that begins with "the server has no" is a catalog table
// the server lacks, which no grant supplies. A server answers a refresh
// catalog it hides from the account as an unknown table, so both answers give
// the refusal's reason there.
const (
	indexesRefusedReason     = "the account may not read system.data_skipping_indices, so the skipping indexes are unknown"
	indexesMissingReason     = "the server has no system.data_skipping_indices table"
	refreshesRefusedReason   = "the account may not read system.view_refreshes, so which views refresh on a schedule is unknown"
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

// snapshotRefusal returns the error a read marked [readscope.Snapshot] gives
// when it reports any part of the database as not inspected, naming each
// part with its reason and the grant that lets the connection's user read
// it, or nil when the read established every part.
//
// Two claims are not parts. The table settings default ("only returned
// tables have inspected ClickHouse settings") is about tables the read did
// not return, and every table of the database is returned with a complete
// claim of its own. A run that leaves row policies out by its selection asked
// for that, and its export says so in its header.
//
// Measured on 24.10 and 26.11, a user whose grants name only its database may
// read system.tables, system.columns and system.row_policies, and gets code
// 497 from system.data_skipping_indices, system.view_refreshes,
// system.grants, system.roles and system.role_grants, and on 26.11 from
// system.resources and system.workloads, which 24.10 does not have. Without
// the refusal a checkpoint by such a user exits 0 and leaves out the skipping
// indexes, the refresh schedules, the roles and their grants, and the
// workload entities an account with those grants writes.
func snapshotRefusal(schema *catalog.Database) error {
	parts := snapshotGaps(schema)
	if len(parts) == 0 {
		return nil
	}
	described := make([]string, len(parts))
	for i, part := range parts {
		described[i] = part.part + " (" + part.reason
		if len(part.tables) > 0 {
			described[i] += "; grant SELECT on " + joinNames(part.tables) + " to the connection's user"
		}
		described[i] += ")"
	}
	return fmt.Errorf("clickhouse: %w: %s", readscope.ErrSnapshotIncomplete, joinNames(described))
}

// snapshotGaps returns the parts of schema its read reports as not inspected,
// in a fixed order: the feature kinds, the views whose refresh schedule is
// unknown, then the roles.
func snapshotGaps(schema *catalog.Database) []unreadPart {
	var parts []unreadPart
	for _, record := range schema.FeatureCoverage.KindRecords() {
		knowledge := record.Knowledge.Unscoped()
		if knowledge.State != schemaext.Uninspected || record.Model.Kind == chschema.TableKind ||
			knowledge.Reason == rowPoliciesLeftOutReason {
			continue
		}
		parts = append(parts, kindPart(record.Model.Kind, knowledge.Reason))
	}
	var views []string
	refreshReason := ""
	for _, record := range schema.FeatureCoverage.SubjectRecords() {
		if record.Knowledge.State != schemaext.Uninspected {
			continue
		}
		if record.Kind == chschema.RefreshKind {
			views = append(views, record.Subject.Name.Source)
			refreshReason = record.Knowledge.Reason
			continue
		}
		parts = append(parts, unreadPart{part: fmt.Sprintf("the %s of %s", record.Kind, record.Subject), reason: record.Knowledge.Reason})
	}
	if len(views) > 0 {
		parts = append(parts, unreadPart{
			part:   "the refresh schedules of materialized views " + joinNames(views),
			reason: refreshReason, tables: grantable(refreshReason, "system.view_refreshes"),
		})
	}
	if record, ok := schema.NotDescribed.Limit(coverage.Role); ok && record.Reason == coverage.NotInspected {
		parts = append(parts, unreadPart{
			part: "the roles, their grants and their memberships", reason: accessCatalogRefused,
			tables: []string{"system.grants", "system.roles", "system.role_grants"},
		})
	}
	return parts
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

// joinNames joins names as a list in prose: "a", "a and b", "a, b and c".
func joinNames(names []string) string {
	if len(names) < 2 {
		return strings.Join(names, "")
	}
	return strings.Join(names[:len(names)-1], ", ") + " and " + names[len(names)-1]
}
