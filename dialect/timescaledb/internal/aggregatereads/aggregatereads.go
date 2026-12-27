// Package aggregatereads says which aggregate another TimescaleDB continuous
// aggregate reads. The comparison uses it to name the aggregates that stand on
// one it drops, and the planner to order the ones it creates and drops.
package aggregatereads

import (
	"slices"

	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/dialect/timescaledb/tsschema"
	"ptah.run/internal/deporder"
	"ptah.run/internal/tableref"
)

// Reads reports whether query, the body of an aggregate, reads relation, a bare
// or schema-qualified name, where names resolve as semantics says.
//
// Only a name in the place of a relation counts. An aggregate often names an
// output column like another aggregate, such as `avg(t) AS temperature` beside
// an aggregate named temperature, and a column keeps no relation from being
// dropped.
func Reads(query, relation string, semantics identifier.Semantics) bool {
	return deporder.QueryReadsRelation(query, relation, platform.Postgres, semantics)
}

// ObservedReads reports whether aggregate, which the server holds, reads
// relation, another aggregate. The server's dependencies name every aggregate it
// reads, so they count and the definition is not read. An observation the
// catalog did not answer for, such as the one a rollback makes of a
// declaration, is read as [Reads] reads a body.
func ObservedReads(aggregate *tsschema.ObservedContinuousAggregate, relation string, semantics identifier.Semantics) bool {
	if aggregate.HypertableName == "" {
		return Reads(aggregate.Definition, relation, semantics)
	}
	identity := semantics.QualifiedTableIdentityKey(relation)
	return slices.ContainsFunc(aggregate.Reads, func(read tsschema.AggregateName) bool {
		return semantics.QualifiedTableIdentityKey(tableref.Canonical(read.Schema, read.Name)) == identity
	})
}
