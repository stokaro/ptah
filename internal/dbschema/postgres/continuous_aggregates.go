package postgres

import (
	"context"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/dialect/timescaledb/tsschema"
)

// timescaleExtension is the extension whose presence decides whether the
// catalog below exists at all.
const timescaleExtension = "timescaledb"

// continuousAggregateCatalog is the view TimescaleDB publishes its continuous
// aggregates through.
//
// The relation only exists where the extension is installed, and the query is
// therefore not run at all where it is not. Asking anyway and tolerating the
// failure is what an earlier draft did, and it was wrong in a way no unit test
// showed: a failed statement ABORTS the enclosing PostgreSQL transaction, so
// every later read answered `current transaction is aborted, commands ignored
// until end of transaction block` (SQLSTATE 25P02). Recovering from an error
// inside a transaction is not a degradation -- there is nothing left to
// degrade to.
const continuousAggregateCatalog = "timescaledb_information.continuous_aggregates"

// continuousAggregateQuery reads the continuous aggregates of one schema.
//
// view_definition is the definition as it was WRITTEN, which is the reason
// this read exists at all. To PostgreSQL a continuous aggregate is an ordinary
// view -- pg_class reports relkind 'v' -- and pg_get_viewdef answers with what
// TimescaleDB rewrote it into:
//
//	SELECT device_id, bucket, avg FROM _timescaledb_internal._materialized_hypertable_2
//
// which names an object in a schema the extension owns and resolves nowhere
// else. The catalog keeps the original SELECT beside it.
const continuousAggregateQuery = `
	SELECT
		c.view_schema,
		c.view_name,
		c.hypertable_schema,
		c.hypertable_name,
		c.materialized_only,
		c.view_definition
	FROM ` + continuousAggregateCatalog + ` c
	WHERE c.view_schema = $1
	ORDER BY c.view_name`

// aggregateReadsQuery reads which aggregates the aggregates of one schema read,
// from the dependencies the server records.
//
// The view an aggregate is queried through depends on the hypertable that holds
// its rows. The direct view, which TimescaleDB keeps beside it, holds the query
// as it was written, so its dependencies are what the aggregate reads: in FROM,
// in a join, and in a LATERAL subquery. The server lets an aggregate join an
// ordinary view that reads another aggregate, and refuses to drop that one all
// the same, so the walk goes on through ordinary views. It stops at an
// aggregate, whose own reads are its own.
const aggregateReadsQuery = `
	WITH RECURSIVE aggregates AS (
		SELECT a.user_view_schema AS schema, a.user_view_name AS name, shown.oid AS shown, direct.oid AS direct
		FROM _timescaledb_catalog.continuous_agg a
		JOIN pg_catalog.pg_namespace shown_in ON shown_in.nspname = a.user_view_schema
		JOIN pg_catalog.pg_class shown ON shown.relnamespace = shown_in.oid AND shown.relname = a.user_view_name
		JOIN pg_catalog.pg_namespace direct_in ON direct_in.nspname = a.direct_view_schema
		JOIN pg_catalog.pg_class direct ON direct.relnamespace = direct_in.oid AND direct.relname = a.direct_view_name
	), reads(reader, relation) AS (
		SELECT shown, direct FROM aggregates WHERE schema = $1
		UNION
		SELECT reads.reader, d.refobjid
		FROM reads
		JOIN pg_catalog.pg_rewrite rule ON rule.ev_class = reads.relation
		JOIN pg_catalog.pg_depend d ON d.classid = 'pg_catalog.pg_rewrite'::pg_catalog.regclass AND d.objid = rule.oid
			AND d.refclassid = 'pg_catalog.pg_class'::pg_catalog.regclass AND d.refobjid <> rule.ev_class
		WHERE NOT EXISTS (SELECT 1 FROM aggregates a WHERE a.shown = reads.relation)
	)
	SELECT reader.name, read.schema, read.name
	FROM reads
	JOIN aggregates reader ON reader.shown = reads.reader
	JOIN aggregates read ON read.shown = reads.relation
	ORDER BY 1, 2, 3`

// hasTimescaleExtension reports whether the extension is installed, from the
// extension list this read already took.
//
// Reading the answer off a list already in hand rather than asking the server
// again is what keeps the aggregate query off a database that would refuse it.
// A server whose preset left the extension read out reports none, which is the
// right answer for the two targets that happens to: neither Spanner nor a
// catalog without pg_extension has TimescaleDB.
func hasTimescaleExtension(installed []string) bool {
	return slices.ContainsFunc(installed, func(name string) bool { return strings.EqualFold(name, timescaleExtension) })
}

// readAggregate is one continuous aggregate a read found.
type readAggregate struct {
	schema, name string
	observed     tsschema.ObservedContinuousAggregate
}

// readContinuousAggregates reads the continuous aggregates of the schemas this
// read covers, and asks nothing at all where the extension is absent.
//
// A failure once the extension IS installed is surfaced rather than swallowed.
// An empty answer there would say "this server has no continuous aggregates",
// which is a claim a failed read cannot make -- and the objects it would hide
// are exactly the ones a plan must not treat as views.
func (r *Reader) readContinuousAggregates(ctx context.Context, installed []string) ([]readAggregate, error) {
	if !hasTimescaleExtension(installed) {
		return nil, nil
	}
	var aggregates []readAggregate
	for _, schemaName := range r.catalogScopes() {
		schemaAggregates, err := r.readContinuousAggregatesForSchema(ctx, schemaName)
		if err != nil {
			return nil, err
		}
		aggregates = append(aggregates, schemaAggregates...)
	}
	return aggregates, nil
}

func (r *Reader) readContinuousAggregatesForSchema(ctx context.Context,
	schemaName string,
) ([]readAggregate, error) {
	rows, err := r.catalogQuery(ctx, continuousAggregateQuery, schemaName)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var aggregates []readAggregate
	for rows.Next() {
		var aggregate readAggregate
		var materializedOnly bool
		if err := rows.Scan(
			&aggregate.schema, &aggregate.name,
			&aggregate.observed.HypertableSchema, &aggregate.observed.HypertableName,
			&materializedOnly, &aggregate.observed.Definition,
		); err != nil {
			return nil, err
		}
		aggregate.schema = r.outputSchema(aggregate.schema)
		aggregate.observed.MaterializedOnly = &materializedOnly
		aggregate.observed.Definition = strings.TrimSpace(aggregate.observed.Definition)
		aggregates = append(aggregates, aggregate)
	}
	if err := rows.Err(); err != nil || len(aggregates) == 0 {
		return nil, err
	}
	return aggregates, r.readAggregateReads(ctx, schemaName, aggregates)
}

// readAggregateReads records on each of aggregates, all of the schema
// schemaName, the other aggregates it reads.
func (r *Reader) readAggregateReads(ctx context.Context, schemaName string, aggregates []readAggregate) error {
	rows, err := r.catalogQuery(ctx, aggregateReadsQuery, schemaName)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var reader string
		var read tsschema.AggregateName
		if err := rows.Scan(&reader, &read.Schema, &read.Name); err != nil {
			return err
		}
		read.Schema = r.referencedSchema(read.Schema)
		if at := slices.IndexFunc(aggregates, func(aggregate readAggregate) bool {
			return aggregate.schema == r.outputSchema(rows.schema) && aggregate.name == reader
		}); at >= 0 {
			aggregates[at].observed.Reads = append(aggregates[at].observed.Reads, read)
		}
	}
	return rows.Err()
}

// withoutContinuousAggregates removes the views that are continuous
// aggregates.
//
// They arrive in the view read because pg_class reports them as views, and
// describing one as a view is wrong in both directions. A plan that drops it
// emits DROP VIEW, which TimescaleDB refuses outright -- measured on 2.29.2:
// `cannot drop continuous aggregate using DROP VIEW`, with a hint naming DROP
// MATERIALIZED VIEW -- so the plan cannot apply and is regenerated on every
// run. A plan that creates it emits CREATE VIEW with the rewritten body, which
// names a relation in a schema the extension owns.
//
// The pinned Atlas community binary describes neither the aggregate nor
// its schema on the same database, which is the same answer arrived at from
// the other side.
func withoutContinuousAggregates(
	views []catalog.View,
	aggregates []readAggregate,
) []catalog.View {
	if len(aggregates) == 0 {
		return views
	}
	excluded := make(map[string]bool, len(aggregates))
	for _, aggregate := range aggregates {
		excluded[continuousAggregateKey(aggregate.schema, aggregate.name)] = true
	}
	kept := make([]catalog.View, 0, len(views))
	for _, view := range views {
		if excluded[continuousAggregateKey(view.Schema, view.Name)] {
			continue
		}
		kept = append(kept, view)
	}
	return kept
}

func continuousAggregateKey(schema, name string) string {
	return strings.ToLower(schema) + "\x00" + strings.ToLower(name)
}
