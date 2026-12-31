package chsource

import (
	"ptah.run/core/selectext"
	"ptah.run/dialect/clickhouse/chschema"
)

// Selections is how a command's scope names the ClickHouse owner's row
// policies. A policy is named through its table, as a PostgreSQL policy is:
// an exclusion takes `orders.tenant[type=policy]` or
// `analytics.orders.tenant[type=policy]`, and an include keeps a policy with
// its table. The policy selector type names the policies of every engine;
// row_policy names a ClickHouse row policy alone, which is what a selector
// written for ClickHouse, such as an atlas.hcl `mode "clickhouse"` block, has
// to name on a project whose other targets have policies of their own.
//
// A workload entity, a resource or a workload, belongs to the server and is
// named by its name alone: `*[type=workload_entity]` leaves every one out and
// keeps the read away from system.resources and system.workloads.
//
// A selector that names every row policy, `*[type=policy]` or
// `*[type=row_policy]`, also keeps the read away from system.row_policies, and
// the read records the policies as not described rather than as none.
func Selections() selectext.Extension {
	return selectext.Extension{Owner: chschema.Owner, Selections: []selectext.Selection{
		{Kind: chschema.RowPolicyKind, Type: "policy", Aliases: []string{"row_policy"}, Naming: selectext.InSchema, OutlivesTable: true},
		{Kind: chschema.WorkloadEntityKind, Type: "workload_entity", Naming: selectext.DatabaseWide},
	}}
}
