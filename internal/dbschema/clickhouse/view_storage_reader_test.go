package clickhouse_test

import (
	"database/sql/driver"
	"slices"
	"strings"
	"testing"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"
	qt "github.com/frankban/quicktest"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/dbschema/clickhouse"
	"ptah.run/internal/dbschema/dbtest"
)

// storedViews are the statements system.tables.create_table_query holds for
// materialized views of each storage shape, as 24.10 and 26.9 store them, and
// what the read knows of each view's storage. rows is what the statement of the
// table that holds the view's rows says after its name, for a view with a
// storage of its own.
var storedViews = []struct {
	name, statement, rows string
	want                  schemaext.Knowledge
}{
	{name: "plain", want: schemaext.Knowledge{State: schemaext.Complete},
		statement: "CREATE MATERIALIZED VIEW analytics.plain (`c` UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192 AS SELECT c FROM analytics.src"},
	{name: "described", want: schemaext.Knowledge{State: schemaext.Complete},
		statement: "CREATE MATERIALIZED VIEW analytics.described (`c` UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192 " +
			"DEFINER = ptah_user SQL SECURITY DEFINER COMMENT 'hello' AS SELECT c FROM analytics.src"},
	{name: "refreshed", want: schemaext.Knowledge{State: schemaext.Complete},
		statement: "CREATE MATERIALIZED VIEW analytics.refreshed REFRESH EVERY 1 HOUR (`c` UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192 AS SELECT c FROM analytics.src"},
	{name: "no_settings", want: schemaext.Knowledge{State: schemaext.Complete},
		statement: "CREATE MATERIALIZED VIEW analytics.no_settings (`c` UInt64) ENGINE = MergeTree ORDER BY tuple() AS SELECT c FROM analytics.src"},
	{name: "keyed", want: schemaext.Knowledge{State: schemaext.Complete},
		statement: "CREATE MATERIALIZED VIEW analytics.keyed (`c` UInt64) ENGINE = MergeTree ORDER BY c SETTINGS index_granularity = 8192 AS SELECT c FROM analytics.src",
		rows:      "(`c` UInt64) ENGINE = MergeTree ORDER BY c SETTINGS index_granularity = 8192"},
	{name: "summed", want: schemaext.Knowledge{State: schemaext.Complete},
		statement: "CREATE MATERIALIZED VIEW analytics.summed (`c` UInt64, `n` UInt64) ENGINE = SummingMergeTree PARTITION BY c % 10 ORDER BY c " +
			"SETTINGS index_granularity = 1024 AS SELECT c, count() AS n FROM analytics.src GROUP BY c",
		rows: "(`c` UInt64, `n` UInt64) ENGINE = SummingMergeTree PARTITION BY c % 10 ORDER BY c SETTINGS index_granularity = 1024"},
	{name: "granular", want: schemaext.Knowledge{State: schemaext.Complete},
		statement: "CREATE MATERIALIZED VIEW analytics.granular (`c` UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1024 AS SELECT c FROM analytics.src",
		rows:      "(`c` UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1024"},
	{name: "expiring", want: schemaext.Knowledge{State: schemaext.Complete},
		statement: "CREATE MATERIALIZED VIEW analytics.expiring (`c` UInt64) ENGINE = MergeTree ORDER BY tuple() TTL toDateTime(c) + toIntervalDay(1) " +
			"SETTINGS index_granularity = 8192 AS SELECT c FROM analytics.src",
		rows: "(`c` UInt64) ENGINE = MergeTree ORDER BY tuple() TTL toDateTime(c) + toIntervalDay(1) SETTINGS index_granularity = 8192"},
	{name: "sampled", want: schemaext.Knowledge{State: schemaext.Complete},
		statement: "CREATE MATERIALIZED VIEW analytics.sampled (`c` UInt64, `v` UInt64) ENGINE = ReplacingMergeTree(v) PRIMARY KEY c ORDER BY (c, v) SAMPLE BY c " +
			"SETTINGS index_granularity = 8192 AS SELECT c, 1 AS v FROM analytics.src",
		rows: "(`c` UInt64, `v` UInt64) ENGINE = ReplacingMergeTree(v) PRIMARY KEY c ORDER BY (c, v) SAMPLE BY c SETTINGS index_granularity = 8192"},
	{name: "in_memory", want: schemaext.Knowledge{State: schemaext.Complete},
		statement: "CREATE MATERIALIZED VIEW analytics.in_memory (`c` UInt64) ENGINE = Memory AS SELECT c FROM analytics.src",
		rows:      "(`c` UInt64) ENGINE = Memory"},
	// A column named like a clause keyword is part of the sorting key, not
	// the start of a COMMENT clause.
	{name: "by_comment", want: schemaext.Knowledge{State: schemaext.Complete},
		statement: "CREATE MATERIALIZED VIEW analytics.by_comment (`comment` String) ENGINE = MergeTree ORDER BY comment AS SELECT comment FROM analytics.src",
		rows:      "(`comment` String) ENGINE = MergeTree ORDER BY comment"},
	// ALTER TABLE on the table that holds the rows changes its statement and
	// leaves the view's as it was, measured on 24.10 and 26.12.
	{name: "altered", want: schemaext.Knowledge{State: schemaext.Complete},
		statement: "CREATE MATERIALIZED VIEW analytics.altered (`c` UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192 AS SELECT c FROM analytics.src",
		rows:      "(`c` UInt64) ENGINE = MergeTree ORDER BY tuple() TTL toDateTime(c) + toIntervalDay(30) SETTINGS index_granularity = 8192, ttl_only_drop_parts = 1"},
	{name: "widened", want: schemaext.Knowledge{State: schemaext.Complete},
		statement: "CREATE MATERIALIZED VIEW analytics.widened (`c` UInt64) ENGINE = MergeTree ORDER BY c AS SELECT c FROM analytics.src",
		rows:      "(`c` UInt64, `extra` String) ENGINE = MergeTree ORDER BY c"},
	{name: "typed", want: schemaext.Knowledge{State: schemaext.Complete},
		statement: "CREATE MATERIALIZED VIEW analytics.typed (`c` UInt64, `n` SimpleAggregateFunction(sum, UInt64)) ENGINE = AggregatingMergeTree ORDER BY c AS SELECT c, count() AS n FROM analytics.src GROUP BY c",
		rows:      "(`c` UInt64, `n` SimpleAggregateFunction(sum, UInt64)) ENGINE = AggregatingMergeTree ORDER BY c"},
	{name: "indexed", want: schemaext.Knowledge{State: schemaext.Complete},
		statement: "CREATE MATERIALIZED VIEW analytics.indexed (`c` UInt64, INDEX i c TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY c AS SELECT c FROM analytics.src",
		rows:      "(`c` UInt64, INDEX i c TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY c"},
	// The default storage with a column the query gives as UInt64.
	{name: "converted", want: schemaext.Knowledge{State: schemaext.Complete},
		statement: "CREATE MATERIALIZED VIEW analytics.converted (`c` UInt64, `n` Int32 CODEC(ZSTD(3))) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192 " +
			"AS SELECT c, count() AS n FROM analytics.src GROUP BY c"},
	// The default storage, whose table was changed after the view was created.
	{name: "recast", want: schemaext.Knowledge{State: schemaext.Complete},
		statement: "CREATE MATERIALIZED VIEW analytics.recast (`c` UInt64) ENGINE = MergeTree ORDER BY tuple() AS SELECT c FROM analytics.src",
		rows:      "(`c` Decimal(20, 2)) ENGINE = MergeTree ORDER BY tuple()"},
	{name: "old_analyzer", want: schemaext.Knowledge{State: schemaext.Complete},
		statement: "CREATE MATERIALIZED VIEW analytics.old_analyzer (`c` UInt64) ENGINE = MergeTree ORDER BY tuple() " +
			"AS SELECT c FROM analytics.src SETTINGS max_threads = 1, allow_experimental_analyzer = 0"},
	{name: "plain_orphaned", want: schemaext.Knowledge{State: schemaext.Complete},
		statement: "CREATE MATERIALIZED VIEW analytics.plain_orphaned (`c` UInt64) ENGINE = MergeTree ORDER BY tuple() AS SELECT c FROM analytics.gone"},
	{name: "orphaned", want: schemaext.Knowledge{State: schemaext.Complete},
		statement: "CREATE MATERIALIZED VIEW analytics.orphaned (`c` UInt64) ENGINE = MergeTree ORDER BY c AS SELECT c FROM analytics.gone",
		rows:      "(`c` UInt64) ENGINE = MergeTree ORDER BY c"},
	{name: "moved", want: schemaext.Knowledge{State: schemaext.Unrepresentable,
		Reason: "the view was created with ENGINE = MergeTree ORDER BY c, and the read did not find the table that holds its rows, whose storage may have changed"},
		statement: "CREATE MATERIALIZED VIEW analytics.moved (`c` UInt64) ENGINE = MergeTree ORDER BY c AS SELECT c FROM analytics.src"},
	// A view that sends its rows to a table is described: the target is the
	// owner's observation, which TestReadSchemaReadsTheViewStorage reads.
	{name: "routed", want: schemaext.Knowledge{State: schemaext.Complete},
		statement: "CREATE MATERIALIZED VIEW analytics.routed TO analytics.dst (`c` UInt64) AS SELECT c FROM analytics.src"},
	{name: "routed_away", want: schemaext.Knowledge{State: schemaext.Complete},
		statement: "CREATE MATERIALIZED VIEW analytics.routed_away TO archive.`my dst` (`c` UInt64) AS SELECT c FROM analytics.src"},
	// A target database named like the AS before the query: 24.10 stores
	// the name bare and 26.11 quotes it, measured on both lines.
	{name: "routed_to_as", want: schemaext.Knowledge{State: schemaext.Complete},
		statement: "CREATE MATERIALIZED VIEW analytics.routed_to_as TO as.dst (`c` UInt64) AS SELECT c FROM analytics.src"},
	{name: "routed_to_quoted_as", want: schemaext.Knowledge{State: schemaext.Complete},
		statement: "CREATE MATERIALIZED VIEW analytics.routed_to_quoted_as TO `as`.dst (`c` UInt64) AS SELECT c FROM analytics.src"},
	{name: "routed_refreshed", want: schemaext.Knowledge{State: schemaext.Complete},
		statement: "CREATE MATERIALIZED VIEW analytics.routed_refreshed REFRESH EVERY 1 HOUR TO analytics.dst (`c` UInt64) AS SELECT c FROM analytics.src"},
	{name: "routed_unreadable", want: schemaext.Knowledge{State: schemaext.Unrepresentable,
		Reason: "the target of TO analytics.dst.x could not be read"},
		statement: "CREATE MATERIALIZED VIEW analytics.routed_unreadable TO analytics.dst.x (`c` UInt64) AS SELECT c FROM analytics.src"},
	{name: "unreadable", want: schemaext.Knowledge{State: schemaext.Unrepresentable,
		Reason: "the storage clause of the stored CREATE statement could not be read"},
		statement: "CREATE MATERIALIZED VIEW analytics.unreadable AS SELECT c FROM analytics.src"},
}

// givenColumns are the columns the server answers DESCRIBE with, for each query
// of storedViews it can resolve.
var givenColumns = map[string][][]driver.Value{
	"SELECT c FROM analytics.src\n)":                          {{"c", "UInt64"}},
	"SELECT c, 1 AS v FROM analytics.src\n)":                  {{"c", "UInt64"}, {"v", "UInt64"}},
	"SELECT c, count() AS n FROM analytics.src GROUP BY c\n)": {{"c", "UInt64"}, {"n", "UInt64"}},
	"SELECT comment FROM analytics.src\n)":                    {{"comment", "String"}},
	"SELECT k FROM analytics.src\n)":                          {{"k", "UInt64"}},
	"SELECT c FROM analytics.src SETTINGS max_threads = 1, allow_experimental_analyzer = 0\n) SETTINGS allow_experimental_analyzer = 0": {{"c", "UInt64"}},
}

// describedQuery answers DESCRIBE of a query as the server does: with the
// query's columns, or with an exception where a table it reads is gone.
func describedQuery(query string) (dbtest.QueryResult, bool, error) {
	described, found := strings.CutPrefix(query, "DESCRIBE TABLE view(")
	if !found {
		return dbtest.QueryResult{}, false, nil
	}
	columns, known := givenColumns[described]
	if !known {
		return dbtest.QueryResult{}, true, &clickhousedriver.Exception{Code: 60, Message: "Unknown table expression identifier 'analytics.gone'"}
	}
	// A session with describe_include_subcolumns gets the parts of a column too.
	result := dbtest.QueryResult{Columns: []string{"name", "type", "is_subcolumn"}, Rows: [][]driver.Value{{"c.null", "UInt8", "1"}}}
	for _, column := range columns {
		result.Rows = append(result.Rows, append(slices.Clone(column), "0"))
	}
	return result, true, nil
}

func storedViewsQuery(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
	if result, answered, err := describedQuery(query); answered {
		return result, err
	}
	if strings.Contains(query, "show_table_uuid_in_table_create_query_if_not_nil") {
		var objects []catalogRow
		for _, view := range storedViews {
			objects = append(objects, withUUID(cleanupRow(view.name, "MaterializedView", view.statement), "u-"+view.name))
			if view.rows != "" {
				name := ".inner_id.u-" + view.name
				objects = append(objects, withUUID(cleanupRow(name, "MergeTree", "CREATE TABLE analytics.`"+name+"` "+view.rows), "t-"+view.name))
			}
		}
		return storageQuery("analytics", objects...).result, nil
	}
	if strings.Contains(query, "engine = 'MaterializedView'") && !strings.Contains(query, "engine_full, partition_key") {
		result := dbtest.QueryResult{Columns: []string{"name", "as_select", "comment", "create_table_query"}}
		for _, view := range storedViews {
			_, body, _ := strings.Cut(view.statement, " AS SELECT ")
			result.Rows = append(result.Rows, []driver.Value{view.name, "SELECT " + body, "", view.statement})
		}
		return result, nil
	}
	return clickHouseViewReaderQuery(query, args)
}

// A materialized view whose storage clause the read cannot take apart is
// recorded as a view whose storage it could not describe, with the reason, so
// nothing reads it as the default storage. Every other view is described: the
// value it carries, or its absence for the default storage, is what the server
// stores.
func TestReadSchemaRecordsUndescribedViewStorage(t *testing.T) {
	c := qt.New(t)
	db := dbtest.OpenOneConnection(t, storedViewsQuery)
	observed, err := clickhouse.NewClickHouseReader(db.SQL, "analytics").ReadSchemaContext(t.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(observed.MatViews, qt.HasLen, len(storedViews))
	identities := objectidentity.NewBuilder(identifier.ForDialect("clickhouse"))
	for _, view := range storedViews {
		t.Run(view.name, func(t *testing.T) {
			c := qt.New(t)
			subject := identities.SchemaScopedParts(objectidentity.KindMatView, "", view.name)
			c.Assert(observed.FeatureCoverage.Lookup(chschema.ViewStorageKind, subject), qt.DeepEquals, view.want)
			c.Assert(observed.FeatureCoverage.Lookup(chschema.RefreshKind, subject).State, qt.Equals, schemaext.Complete)
		})
	}
}

// TestReadSchemaReadsTheViewStorage reads the table a view created with TO
// sends its rows to as the owner's observation. A target in the view's own
// database is read without the database, so a description of the view names
// the table wherever it is applied; a target in another database keeps it.
// Measured on 26.11: CREATE MATERIALIZED VIEW mv TO dst AS SELECT id FROM
// src is stored as `CREATE MATERIALIZED VIEW db.mv TO db.dst (`id` Int32) AS
// SELECT id FROM db.src`.
//
// A view that keeps its rows in a table of its own carries the clause the
// server stores for that table now, with the sorting key as the primary key
// where the clause names none, and a view with the default storage carries
// nothing. Beside the clause stands the column list of that table, and the
// clause carries it too where the query does not give the same columns, or where
// the server did not say, with its answer. A view with the default storage
// carries a value there too.
//
// A query that selects the analyzer is asked about in a statement that selects
// it as well, which 24.10 and 26.3 require.
func TestReadSchemaReadsTheViewStorage(t *testing.T) {
	c := qt.New(t)
	db := dbtest.OpenOneConnection(t, storedViewsQuery)
	observed, err := clickhouse.NewClickHouseReader(db.SQL, "analytics").ReadSchemaContext(t.Context())
	c.Assert(err, qt.IsNil)
	facets := make(map[string]schemaext.Facets, len(observed.MatViews))
	for _, view := range observed.MatViews {
		facets[view.Name] = view.Facets
	}
	tests := []struct {
		view string
		want *chschema.ObservedViewStorage
	}{
		{view: "routed", want: &chschema.ObservedViewStorage{ViewTarget: chschema.ViewTarget{Table: "dst"}}},
		{view: "routed_away", want: &chschema.ObservedViewStorage{ViewTarget: chschema.ViewTarget{Schema: "archive", Table: "my dst"}}},
		{view: "routed_refreshed", want: &chschema.ObservedViewStorage{ViewTarget: chschema.ViewTarget{Table: "dst"}}},
		{view: "routed_to_as", want: &chschema.ObservedViewStorage{ViewTarget: chschema.ViewTarget{Schema: "as", Table: "dst"}}},
		{view: "routed_to_quoted_as", want: &chschema.ObservedViewStorage{ViewTarget: chschema.ViewTarget{Schema: "as", Table: "dst"}}},
		{view: "plain"},
		{view: "described"},
		{view: "no_settings"},
		{view: "unreadable"},
		{view: "widened", want: &chschema.ObservedViewStorage{StoredColumns: "`c` UInt64, `extra` String", Inner: &chschema.InnerStorage{
			Columns: "`c` UInt64, `extra` String", Engine: "MergeTree", OrderBy: "c", PrimaryKey: "c",
		}}},
		{view: "recast", want: &chschema.ObservedViewStorage{StoredColumns: "`c` Decimal(20, 2)", Inner: &chschema.InnerStorage{
			Columns: "`c` Decimal(20, 2)", Engine: "MergeTree", OrderBy: "tuple()", PrimaryKey: "tuple()",
		}}},
		{view: "old_analyzer"},
		{view: "orphaned", want: &chschema.ObservedViewStorage{
			StoredColumns: "`c` UInt64", ColumnsUnread: "Unknown table expression identifier 'analytics.gone'",
			Inner: &chschema.InnerStorage{Columns: "`c` UInt64", Engine: "MergeTree", OrderBy: "c", PrimaryKey: "c"},
		}},
		{view: "plain_orphaned", want: &chschema.ObservedViewStorage{
			StoredColumns: "`c` UInt64", ColumnsUnread: "Unknown table expression identifier 'analytics.gone'",
			Inner: &chschema.InnerStorage{Columns: "`c` UInt64", Engine: "MergeTree", OrderBy: "tuple()", PrimaryKey: "tuple()"},
		}},
		{view: "moved"},
		{view: "typed", want: &chschema.ObservedViewStorage{StoredColumns: "`c` UInt64, `n` SimpleAggregateFunction(sum, UInt64)", Inner: &chschema.InnerStorage{
			Columns: "`c` UInt64, `n` SimpleAggregateFunction(sum, UInt64)", Engine: "AggregatingMergeTree", OrderBy: "c", PrimaryKey: "c",
		}}},
		{view: "indexed", want: &chschema.ObservedViewStorage{StoredColumns: "`c` UInt64, INDEX i c TYPE minmax GRANULARITY 1", Inner: &chschema.InnerStorage{
			Columns: "`c` UInt64, INDEX i c TYPE minmax GRANULARITY 1", Engine: "MergeTree", OrderBy: "c", PrimaryKey: "c",
		}}},
		{view: "converted", want: &chschema.ObservedViewStorage{StoredColumns: "`c` UInt64, `n` Int32 CODEC(ZSTD(3))", Inner: &chschema.InnerStorage{
			Columns: "`c` UInt64, `n` Int32 CODEC(ZSTD(3))", Engine: "MergeTree", OrderBy: "tuple()", PrimaryKey: "tuple()",
		}}},
		{view: "altered", want: &chschema.ObservedViewStorage{StoredColumns: "`c` UInt64", Inner: &chschema.InnerStorage{
			Engine: "MergeTree", OrderBy: "tuple()", PrimaryKey: "tuple()", TTL: "toDateTime(c) + toIntervalDay(30)",
			Settings: "index_granularity = 8192, ttl_only_drop_parts = 1",
		}}},
		{view: "keyed", want: &chschema.ObservedViewStorage{StoredColumns: "`c` UInt64", Inner: &chschema.InnerStorage{
			Engine: "MergeTree", OrderBy: "c", PrimaryKey: "c", Settings: "index_granularity = 8192",
		}}},
		{view: "summed", want: &chschema.ObservedViewStorage{StoredColumns: "`c` UInt64, `n` UInt64", Inner: &chschema.InnerStorage{
			Engine: "SummingMergeTree", PartitionBy: "c % 10", OrderBy: "c", PrimaryKey: "c", Settings: "index_granularity = 1024",
		}}},
		{view: "granular", want: &chschema.ObservedViewStorage{StoredColumns: "`c` UInt64", Inner: &chschema.InnerStorage{
			Engine: "MergeTree", OrderBy: "tuple()", PrimaryKey: "tuple()", Settings: "index_granularity = 1024",
		}}},
		{view: "expiring", want: &chschema.ObservedViewStorage{StoredColumns: "`c` UInt64", Inner: &chschema.InnerStorage{
			Engine: "MergeTree", OrderBy: "tuple()", PrimaryKey: "tuple()", TTL: "toDateTime(c) + toIntervalDay(1)", Settings: "index_granularity = 8192",
		}}},
		{view: "by_comment", want: &chschema.ObservedViewStorage{StoredColumns: "`comment` String", Inner: &chschema.InnerStorage{
			Engine: "MergeTree", OrderBy: "comment", PrimaryKey: "comment",
		}}},
		{view: "sampled", want: &chschema.ObservedViewStorage{StoredColumns: "`c` UInt64, `v` UInt64", Inner: &chschema.InnerStorage{
			Engine: "ReplacingMergeTree(v)", OrderBy: "(c, v)", PrimaryKey: "c", SampleBy: "c", Settings: "index_granularity = 8192",
		}}},
		{view: "in_memory", want: &chschema.ObservedViewStorage{StoredColumns: "`c` UInt64", Inner: &chschema.InnerStorage{Engine: "Memory"}}},
	}
	for _, test := range tests {
		t.Run(test.view, func(t *testing.T) {
			c := qt.New(t)

			got, _, err := schemaext.FacetAs[*chschema.ObservedViewStorage](facets[test.view], chschema.ViewStorageKind)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// replicatedViewQuery answers the reader of database analytics for one
// materialized view whose storage is a Replicated engine at path, as the
// server stores it with Keeper, on a server whose default_replica_path is
// serverPath.
func replicatedViewQuery(path, serverPath string) dbtest.QueryHandler {
	rows := "(`k` UInt64) ENGINE = ReplicatedReplacingMergeTree('" + path + "', '{replica}', k) ORDER BY k SETTINGS index_granularity = 8192"
	statement := "CREATE MATERIALIZED VIEW analytics.latest " + rows + " AS SELECT k FROM analytics.src"
	return func(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
		if result, answered, err := describedQuery(query); answered {
			return result, err
		}
		switch {
		case strings.Contains(query, "show_table_uuid_in_table_create_query_if_not_nil"):
			return storageQuery("analytics", withUUID(cleanupRow("latest", "MaterializedView", statement), "u1"),
				withUUID(cleanupRow(".inner_id.u1", "ReplicatedReplacingMergeTree", "CREATE TABLE analytics.`.inner_id.u1` "+rows), "t1")).result, nil
		case strings.Contains(query, "FROM system.server_settings"):
			return dbtest.QueryResult{Columns: []string{"name", "value"}, Rows: [][]driver.Value{
				{"default_replica_path", serverPath}, {"default_replica_name", "{replica}"},
			}}, nil
		case strings.Contains(query, "engine = 'MaterializedView'") && !strings.Contains(query, "engine_full, partition_key"):
			return dbtest.QueryResult{Columns: []string{"name", "as_select", "comment", "create_table_query"}, Rows: [][]driver.Value{
				{"latest", "SELECT k FROM analytics.src", "", statement},
			}}, nil
		}
		return clickHouseViewReaderQuery(query, args)
	}
}

// TestReadSchemaReadsTheReplicaDefaultsOfAViewStorage records, beside a
// Replicated engine, the Keeper path the server gives the view's inner table,
// so a declaration of the bare engine compares equal to it. Measured on 24.10
// and 26.12, a server whose default path names {database} and {table} fills
// them in from the inner table, ".inner_id.<the view's UUID>", not from the
// view.
func TestReadSchemaReadsTheReplicaDefaultsOfAViewStorage(t *testing.T) {
	tests := []struct {
		name, path, serverPath, want string
	}{
		{
			name: "the path Ptah's servers ship with",
			path: "/clickhouse/tables/{uuid}/{shard}", serverPath: "/clickhouse/tables/{uuid}/{shard}",
			want: "/clickhouse/tables/{uuid}/{shard}",
		},
		{
			name: "a path that names the database and the table",
			path: "/clickhouse/tables/analytics/.inner_id.u1/{shard}", serverPath: "/clickhouse/tables/{database}/{table}/{shard}",
			want: "/clickhouse/tables/analytics/.inner_id.u1/{shard}",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.OpenOneConnection(t, replicatedViewQuery(test.path, test.serverPath))

			observed, err := clickhouse.NewClickHouseReader(db.SQL, "analytics").ReadSchemaContext(t.Context())

			c.Assert(err, qt.IsNil)
			c.Assert(observed.MatViews, qt.HasLen, 1)
			got, _, err := schemaext.FacetAs[*chschema.ObservedViewStorage](observed.MatViews[0].Facets, chschema.ViewStorageKind)
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, &chschema.ObservedViewStorage{
				Inner: &chschema.InnerStorage{
					Engine:  "ReplicatedReplacingMergeTree('" + test.path + "', '{replica}', k)",
					OrderBy: "k", PrimaryKey: "k", Settings: "index_granularity = 8192",
				},
				ReplicaDefaults: chschema.ReplicaDefaults{Path: test.want, Name: "{replica}"},
				StoredColumns:   "`k` UInt64",
			})
		})
	}
}
