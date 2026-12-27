package aggregatereads_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/identifier"
	"ptah.run/dialect/timescaledb/internal/aggregatereads"
)

// TestReads_HappyPath pins that a name counts as a read only in the place of a
// relation. The bodies are what an author writes and what the server prints
// back.
func TestReads_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name, query string
		want        bool
	}{
		{name: "FROM", query: "SELECT time_bucket('1 day', bucket) AS day, avg(t) FROM temperature GROUP BY 1", want: true},
		{name: "a qualified name", query: `SELECT max(x.t) FROM "public"."temperature" x GROUP BY 1`, want: true},
		{name: "a join", query: "SELECT r.bucket, avg(r.t) FROM readings r JOIN temperature USING (bucket) GROUP BY 1", want: true},
		{name: "a query in FROM", query: "SELECT day, max(t) FROM (SELECT time_bucket('1 day', bucket) AS day, t FROM temperature) q GROUP BY 1", want: true},
		{name: "an output column", query: "SELECT time_bucket('1 day', time) AS day, avg(t) AS temperature FROM readings GROUP BY 1"},
		{name: "a column", query: "SELECT time_bucket('1 day', time) AS day, avg(temperature) AS t FROM readings GROUP BY 1"},
		{name: "a qualified column", query: "SELECT time_bucket('1 day', readings.time) AS day, avg(readings.temperature) FROM readings GROUP BY 1, readings.temperature"},
		{name: "the relation of another schema", query: "SELECT avg(t) FROM other.temperature GROUP BY 1"},
		{name: "a string", query: "SELECT avg(t), 'FROM temperature' AS note FROM readings GROUP BY 2"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			semantics := identifier.ForDialect("postgres")
			semantics.SearchPath = []string{"public"}

			c.Assert(aggregatereads.Reads(test.query, "public.temperature", semantics), qt.Equals, test.want)
		})
	}
}
