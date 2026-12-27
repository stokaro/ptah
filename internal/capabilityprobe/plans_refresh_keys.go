package capabilityprobe

import (
	"context"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
)

// refreshStatements build a refreshable view that depends on another one, then
// change its schedule with the dependency written without a database.
var refreshStatements = []string{
	"CREATE TABLE rdd_src (id Int64) ENGINE=MergeTree ORDER BY id",
	"CREATE MATERIALIZED VIEW rdd_first REFRESH EVERY 1 YEAR ENGINE=MergeTree ORDER BY id AS SELECT id FROM rdd_src",
	"CREATE MATERIALIZED VIEW rdd REFRESH EVERY 1 YEAR DEPENDS ON rdd_first ENGINE=MergeTree ORDER BY id AS SELECT id FROM rdd_src",
	"ALTER TABLE rdd MODIFY REFRESH EVERY 2 YEAR DEPENDS ON rdd_first",
}

// refreshReadBack counts the stored definitions of the changed view that name
// the database of the dependency.
const refreshReadBack = "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'rdd' " +
	"AND position(create_table_query, 'EVERY 2 YEAR DEPENDS ON ' || currentDatabase() || '.rdd_first') > 0"

// withRefreshDependency adds the question whether MODIFY REFRESH resolves a
// dependency written without its database. ClickHouse is asked by reading the
// stored definition back, since every line accepts the statement. Every other
// engine keeps no refresh schedule in the definition of a materialized view and
// refuses the statement as a syntax error, which decides the key false.
func withRefreshDependency(p plan, dialect string) plan {
	if dialect == platform.ClickHouse {
		p.experiments = append(p.experiments, refreshDependencyDatabase())
		return p
	}
	p.experiments = append(p.experiments, acceptanceNote(capability.RefreshDependencyDatabase, nil,
		refreshStatements[len(refreshStatements)-1],
		"MODIFY REFRESH is ClickHouse's; this engine keeps no refresh schedule in the definition of a materialized view"))
	return p
}

// refreshDependencyDatabase decides capability.RefreshDependencyDatabase. 24.10
// takes refreshable views only behind a setting, which each CREATE states in
// its own SETTINGS clause where the server needs it, so a refused CREATE there
// is retried with the setting.
func refreshDependencyDatabase() experiment {
	key := capability.RefreshDependencyDatabase
	return experiment{
		decides: []capability.Capability{key},
		decide: func(ctx context.Context, s *session) (verdicts, []Attempt) {
			var attempts []Attempt
			for _, statement := range refreshStatements {
				ran := s.exec(ctx, statement)
				attempts = append(attempts, ran)
				if !ran.Accepted {
					retried := s.exec(ctx, statement+" SETTINGS allow_experimental_refreshable_materialized_view = 1")
					attempts = append(attempts, retried)
					ran = retried
				}
				if !ran.Accepted {
					return verdicts{key: cannotDecide("the statement %q was refused (%s), so there is no stored schedule to read",
						collapse(statement), collapse(ran.ServerErr))}, attempts
				}
			}
			resolved, read := s.query(ctx, refreshReadBack)
			attempts = append(attempts, read)
			if !read.Accepted {
				return verdicts{key: cannotDecide("the read-back %q was refused (%s)", collapse(refreshReadBack), collapse(read.ServerErr))}, attempts
			}
			if resolved != 1 {
				return verdicts{key: annotated(false, "the server stored the dependency without its database, and no view matches that name")}, attempts
			}
			return verdicts{key: decided(true)}, attempts
		},
	}
}
