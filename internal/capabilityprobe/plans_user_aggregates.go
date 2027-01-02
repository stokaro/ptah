package capabilityprobe

import "ptah.run/core/platform/capability"

// withUserAggregates asks whether the server creates an aggregate of the
// user's and replaces one in place. Every engine is asked PostgreSQL's
// statements, whose refusal is the measurement: CockroachDB has aggregates and
// no statement that creates one, and PostgreSQL before 12 creates an aggregate
// it cannot replace.
func withUserAggregates(p plan) plan {
	p.experiments = append(p.experiments, all(capability.UserAggregates, nil,
		"CREATE AGGREGATE uag_sum(bigint)(SFUNC = int8pl, STYPE = bigint)",
		"CREATE OR REPLACE AGGREGATE uag_sum(bigint)(SFUNC = int8pl, STYPE = bigint, INITCOND = '0')"))
	return p
}
