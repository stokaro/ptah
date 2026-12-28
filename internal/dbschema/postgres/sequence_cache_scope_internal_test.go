package postgres

// White-box testing required: whether a sequence caches per session is read
// by readSequenceCacheScopes and by the identity options, between catalog
// reads. Nothing exported shows it apart from a whole schema read, which a
// fake server would have to answer statement by statement.

import (
	"database/sql/driver"
	"math"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/internal/dbschema/dbtest"
)

// showCreateSequence answers SHOW CREATE SEQUENCE with what CockroachDB
// v26.4.1 printed for each sequence of public: c was created with PER SESSION
// CACHE 5, b with CACHE 10, and the sequence whose name holds the words
// PER SESSION CACHE with CACHE 4.
func showCreateSequence(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
	statements := map[string]string{
		`"public"."c"`: "CREATE SEQUENCE public.c MINVALUE 1 MAXVALUE 9223372036854775807 INCREMENT 1 START 1 PER SESSION CACHE 5;",
		`"public"."b"`: "CREATE SEQUENCE public.b MINVALUE 1 MAXVALUE 9223372036854775807 INCREMENT 1 START 1 PER NODE CACHE 10;",
		`"public"."we.ird PER SESSION CACHE 4"`: `CREATE SEQUENCE public."we.ird PER SESSION CACHE 4" MINVALUE 1 ` +
			`MAXVALUE 9223372036854775807 INCREMENT 1 START 1 PER NODE CACHE 4;`,
	}
	for name, statement := range statements {
		if strings.HasSuffix(query, "SHOW CREATE SEQUENCE "+name+"]") {
			return dbtest.QueryResult{Columns: []string{"create_statement"}, Rows: [][]driver.Value{{statement}}}, nil
		}
	}
	return dbtest.QueryResult{Columns: []string{"create_statement"}}, nil
}

// cachedSequencesOfPublic are the sequences [showCreateSequence] describes,
// with their caches as pg_sequences.cache_size reads them, and a with the
// default cache of 1.
func cachedSequencesOfPublic() []catalog.Sequence {
	return []catalog.Sequence{
		{Name: "a", Cache: new(int64(1))},
		{Name: "b", Cache: new(int64(10))},
		{Name: "c", Cache: new(int64(5))},
		{Name: "we.ird PER SESSION CACHE 4", Cache: new(int64(4))},
	}
}

// A CockroachDB read asks SHOW CREATE SEQUENCE about each sequence that
// caches more than one value, and only the statement's end names the scope.
func TestReadSequenceCacheScopes_ReadsTheScopeOnCockroachDB(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(t, showCreateSequence)
	reader := &Reader{db: db.SQL, dialect: platform.CockroachDB, schema: "public", caps: capability.CockroachDB26()}
	sequences := cachedSequencesOfPublic()

	c.Assert(reader.readSequenceCacheScopes(t.Context(), "public", sequences), qt.IsNil)

	scopes := make(map[string]bool)
	for _, sequence := range sequences {
		scopes[sequence.Name] = sequence.CachePerSession
	}
	c.Assert(scopes, qt.DeepEquals, map[string]bool{"a": false, "b": false, "c": true, "we.ird PER SESSION CACHE 4": false})
	c.Assert(db.QueryCount(), qt.Equals, 3)
}

// PostgreSQL knows no scope, so its read asks nothing.
func TestReadSequenceCacheScopes_AsksNothingOnPostgreSQL(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(t, showCreateSequence)
	reader := &Reader{db: db.SQL, dialect: platform.Postgres, schema: "public", caps: capability.Postgres18()}
	sequences := cachedSequencesOfPublic()

	c.Assert(reader.readSequenceCacheScopes(t.Context(), "public", sequences), qt.IsNil)

	c.Assert(sequences[2].CachePerSession, qt.IsFalse)
	c.Assert(db.QueryCount(), qt.Equals, 0)
}

// An identity's cache is spelled in its scope, and a cache the server takes
// by default is left out whatever its scope.
func TestIdentitySequenceOptions_SpellsTheCacheScope(t *testing.T) {
	tests := []struct {
		name       string
		cache      int64
		perSession bool
		floor      int64
		want       string
	}{
		{name: "per session", cache: 5, perSession: true, floor: 1, want: "PER SESSION CACHE 5"},
		{name: "per node", cache: 5, floor: 1, want: "CACHE 5"},
		{name: "the default cache", cache: 100, perSession: true, floor: 100, want: ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			sequence := identitySequence{
				start: 1, increment: 1, minValue: 1, maxValue: math.MaxInt64, cache: test.cache, cachePerSession: test.perSession,
			}

			_, _, options := sequence.options("bigint", test.floor)

			c.Assert(options, qt.Equals, test.want)
		})
	}
}

func TestIdentitySequenceOptions_StartAtOne(t *testing.T) {
	tests := []struct {
		name                        string
		increment, minimum, maximum int64
		start, options              string
	}{
		{name: "ascending starts above the minimum", increment: 1, minimum: 0, maximum: math.MaxInt32, start: "1", options: "START WITH 1 MINVALUE 0"},
		{name: "descending starts below the maximum", increment: -1, minimum: math.MinInt32, maximum: 5, start: "1", options: "START WITH 1 INCREMENT BY -1 MAXVALUE 5"},
		{name: "ascending starts at the minimum", increment: 1, minimum: 1, maximum: math.MaxInt32},
		{name: "descending starts at the maximum", increment: -1, minimum: math.MinInt32, maximum: 1, options: "INCREMENT BY -1 MAXVALUE 1"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			seq := identitySequence{start: 1, increment: test.increment, minValue: test.minimum, maxValue: test.maximum, cache: 1}
			start, _, options := seq.options("integer", 1)
			c.Assert(start, qt.Equals, test.start)
			c.Assert(options, qt.Equals, test.options)
		})
	}
}
