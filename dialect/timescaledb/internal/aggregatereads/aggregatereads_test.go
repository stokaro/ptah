package aggregatereads_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/identifier"
	"ptah.run/dialect/timescaledb/internal/aggregatereads"
	"ptah.run/dialect/timescaledb/tsschema"
)

// resolvesInPublic is a session that finds a bare name in the schema public.
func resolvesInPublic() identifier.Semantics {
	semantics := identifier.ForDialect("postgres")
	semantics.SearchPath = []string{"public"}
	return semantics
}

// TestReads_ARelation pins that a query reads the aggregate hourly wherever a
// relation can appear in it. The queries are what an author writes and what
// the server prints back, which puts a join of the FROM clause in parentheses.
func TestReads_ARelation(t *testing.T) {
	for _, query := range []string{
		"SELECT time_bucket('1 day', h.bucket) AS day, d.name, avg(h.t) AS t FROM (hourly h JOIN devices d ON ((d.id = h.device))) GROUP BY (time_bucket('1 day'::interval, h.bucket)), d.name",
		"SELECT x FROM hourly",
		"SELECT x FROM r, hourly",
		"SELECT x FROM r AS q, hourly h",
		"SELECT x FROM r q, hourly h",
		"SELECT x FROM hourly, r",
		"SELECT x FROM r, s, hourly",
		"SELECT x FROM (SELECT * FROM hourly) q",
		"SELECT x FROM r WHERE id IN (SELECT id FROM hourly)",
		"SELECT (SELECT max(x) FROM hourly) FROM r",
		"WITH c AS (SELECT * FROM hourly) SELECT * FROM c",
		"WITH c AS MATERIALIZED (SELECT * FROM hourly) SELECT * FROM c",
		`SELECT x FROM "hourly"`,
		`SELECT x FROM public.hourly`,
		`SELECT x FROM "public"."hourly"`,
		`SELECT x FROM public . hourly`,
		"SELECT x FROM r CROSS JOIN LATERAL (SELECT * FROM hourly) l",
		"SELECT x FROM r, LATERAL (SELECT * FROM hourly) l",
		"SELECT x FROM r JOIN hourly USING (id)",
		"SELECT x FROM r LEFT OUTER JOIN hourly h ON h.id = r.id",
		"SELECT x FROM r NATURAL JOIN hourly",
		"SELECT x FROM ONLY hourly",
		"SELECT x FROM ONLY (hourly)",
		"SELECT x FROM hourly*",
		"SELECT x FROM (hourly JOIN r USING (id))",
		"SELECT x FROM ((hourly CROSS JOIN r))",
		"SELECT x FROM (r JOIN hourly USING (id))",
		"SELECT x FROM r UNION ALL SELECT x FROM hourly",
		"SELECT x FROM /* c */ hourly",
		"SELECT x FROM -- c\n hourly",
		"TABLE hourly",
		"SELECT x FROM r TABLESAMPLE SYSTEM (1), hourly",
		"SELECT x FROM generate_series(1,2) g, hourly",
		"SELECT x FROM r AS q(a, b), hourly",
		"SELECT x FROM r q (a, b), hourly",
		"SELECT x FROM ROWS FROM (generate_series(1,2)) AS z, hourly",
		"SELECT x FROM HOURLY",
		"SELECT time_bucket('1 day', bucket) AS day FROM public.hourly GROUP BY 1",
	} {
		t.Run(query, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(aggregatereads.Reads(query, "public.hourly", resolvesInPublic()), qt.IsTrue)
		})
	}
}

// TestReads_NoRelation pins that a name in any other place reads no aggregate:
// a column, an alias, a common table expression, a string, and what follows
// the FROM of an expression.
func TestReads_NoRelation(t *testing.T) {
	for _, query := range []string{
		"SELECT time_bucket('1 day', time) AS day, avg(t) AS hourly FROM readings GROUP BY 1",
		"SELECT time_bucket('1 day', readings.time) AS day, avg(readings.hourly) FROM readings GROUP BY 1, readings.hourly",
		"SELECT avg(t), 'FROM hourly' AS note FROM readings GROUP BY 2",
		"SELECT count(*) FROM readings WHERE a IS NOT DISTINCT FROM hourly",
		"WITH hourly AS (SELECT * FROM r) SELECT * FROM hourly",
		`SELECT x FROM other.hourly`,
		"SELECT avg(t) AS hourly FROM r",
		"SELECT hourly FROM r",
		"SELECT r.hourly FROM r",
		"SELECT EXTRACT(hour FROM hourly) FROM r",
		"SELECT x FROM r hourly",
		"SELECT x FROM r AS hourly",
		"SELECT x FROM r, s hourly",
		"SELECT trim(both 'x' from hourly) FROM r",
		"SELECT substring(a from hourly for 2) FROM r",
		"SELECT a IS DISTINCT FROM hourly FROM r",
		"SELECT 'FROM hourly' FROM r",
		"SELECT x FROM r GROUP BY hourly, y",
		"SELECT x FROM r ORDER BY a, hourly",
		"SELECT x, hourly FROM r",
		"SELECT overlay(a placing b from hourly) FROM r",
		"SELECT x FROM f(a, hourly) z",
	} {
		t.Run(query, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(aggregatereads.Reads(query, "public.hourly", resolvesInPublic()), qt.IsFalse)
		})
	}
}

// TestObservedReads pins that the server's dependencies decide for an aggregate the
// server holds, whatever its definition looks like, and that the definition
// decides where the catalog did not answer.
func TestObservedReads(t *testing.T) {
	const reads, readsNot = "SELECT x FROM hourly", "SELECT x FROM readings"
	reading := func(aggregates ...tsschema.AggregateName) tsschema.ObservedContinuousAggregate {
		return tsschema.ObservedContinuousAggregate{Definition: readsNot, HypertableSchema: "public", HypertableName: "readings", Reads: aggregates}
	}
	for _, test := range []struct {
		name     string
		observed tsschema.ObservedContinuousAggregate
		want     bool
	}{
		{name: "one it reads", observed: reading(tsschema.AggregateName{Schema: "public", Name: "hourly"}), want: true},
		{name: "a second one it reads", observed: reading(tsschema.AggregateName{Schema: "public", Name: "daily"}, tsschema.AggregateName{Schema: "public", Name: "hourly"}), want: true},
		{name: "one the read leaves unqualified", observed: reading(tsschema.AggregateName{Name: "hourly"}), want: true},
		{name: "another one", observed: reading(tsschema.AggregateName{Schema: "public", Name: "daily"})},
		{name: "one of another schema", observed: reading(tsschema.AggregateName{Schema: "other", Name: "hourly"})},
		{name: "none, whatever the definition says", observed: tsschema.ObservedContinuousAggregate{Definition: reads, HypertableSchema: "public", HypertableName: "readings"}},
		{name: "a definition alone", observed: tsschema.ObservedContinuousAggregate{Definition: reads}, want: true},
		{name: "a definition alone that reads another relation", observed: tsschema.ObservedContinuousAggregate{Definition: readsNot}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(aggregatereads.ObservedReads(&test.observed, "public.hourly", resolvesInPublic()), qt.Equals, test.want)
		})
	}
}
