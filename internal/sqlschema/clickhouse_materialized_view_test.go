package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/dialect/clickhouse/chsource"
	"ptah.run/engine/builtin"
	"ptah.run/internal/chserversource"
)

// readClickHouseRefresh reads one materialized view from a ClickHouse schema
// file and returns its declared refresh schedule and whether it has one.
func readClickHouseRefresh(c *qt.C, sql string) (*chschema.DesiredRefresh, bool) {
	c.Helper()
	database, _, err := readWithOwners([]byte(sql), platform.ClickHouse)
	c.Assert(err, qt.IsNil)
	c.Assert(database.MaterializedViews, qt.HasLen, 1)
	c.Assert(database.MaterializedViews[0].Body, qt.Equals, "SELECT count() AS c FROM src")
	coverage := must.Must(chsource.RefreshCoverage())
	coverage = must.Must(coverage.Combine(must.Must(chsource.RowPolicyCoverage())))
	// A ClickHouse document states each column's CODEC and TTL where it
	// defines the column, so it covers both for every column.
	coverage = must.Must(coverage.Combine(must.Must(chschema.ColumnCoverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil))))
	// It can declare every settings profile and named collection of the server.
	coverage = must.Must(coverage.Combine(must.Must(chserversource.ProfileCoverage())))
	coverage = must.Must(coverage.Combine(must.Must(chserversource.CollectionCoverage())))
	c.Assert(database.FeatureCoverage, qt.DeepEquals, coverage)
	refresh, found, err := schemaext.FacetAs[*chschema.DesiredRefresh](database.MaterializedViews[0].Facets, chschema.RefreshKind)
	c.Assert(err, qt.IsNil)
	return refresh, found
}

// TestRead_ClickHouseMaterializedViewRefresh_HappyPath pins that a ClickHouse
// schema file declares a refresh schedule the way an annotation does.
//
// The reader refused `CREATE MATERIALIZED VIEW ... REFRESH` with "expected
// 'AS', got 'REFRESH'", so no SQL source could state a schedule on either
// side of a diff (stokaro/ptah#4298).
func TestRead_ClickHouseMaterializedViewRefresh_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want string
	}{
		{
			name: "schedule with a line comment",
			sql:  "CREATE MATERIALIZED VIEW hourly REFRESH EVERY 1 HOUR -- hourly\nENGINE = MergeTree ORDER BY tuple() AS SELECT count() AS c FROM src;",
			want: "EVERY 1 HOUR",
		},
		{
			name: "schedule and storage",
			sql:  "CREATE MATERIALIZED VIEW hourly REFRESH EVERY 1 HOUR ENGINE = MergeTree ORDER BY tuple() AS SELECT count() AS c FROM src;",
			want: "EVERY 1 HOUR",
		},
		{
			name: "schedule only, in another spelling",
			sql:  "CREATE MATERIALIZED VIEW hourly REFRESH every 60 minute offset 5 minute APPEND AS SELECT count() AS c FROM src;",
			want: "EVERY 1 HOUR OFFSET 5 MINUTE APPEND",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			refresh, found := readClickHouseRefresh(c, test.sql)
			c.Assert(found, qt.IsTrue)
			c.Assert(refresh.Clause(), qt.Equals, test.want)
		})
	}
}

// TestRead_ClickHouseMaterializedViewWithoutRefresh is the control: a view
// with no REFRESH clause declares none, with or without the storage clause.
func TestRead_ClickHouseMaterializedViewWithoutRefresh(t *testing.T) {
	tests := []struct {
		name string
		sql  string
	}{
		{
			name: "storage, lower-case keywords",
			sql:  "CREATE MATERIALIZED VIEW hourly engine = MergeTree order by tuple() AS SELECT count() AS c FROM src;",
		},
		{
			name: "no clause",
			sql:  "CREATE MATERIALIZED VIEW hourly AS SELECT count() AS c FROM src;",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, found := readClickHouseRefresh(c, test.sql)
			c.Assert(found, qt.IsFalse)
		})
	}
}

// TestRead_ClickHouseMaterializedViewRefresh_FailurePath refuses a schedule
// the owner's grammar rejects.
func TestRead_ClickHouseMaterializedViewRefresh_FailurePath(t *testing.T) {
	c := qt.New(t)
	database, _, err := readWithOwners([]byte(
		"CREATE MATERIALIZED VIEW hourly REFRESH EVERY 1 HOUR SETTINGS refresh_retries = 2 AS SELECT count() AS c FROM src;",
	), platform.ClickHouse)
	c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
	c.Assert(err, qt.ErrorMatches, `(?s)materialized view hourly: REFRESH: .*`)
	c.Assert(database.MaterializedViews, qt.HasLen, 0)
}

// TestRead_ClickHouseRenderedMaterializedViewReadsBack holds the reader's
// storage clause to the renderer's: a view the ClickHouse renderer writes,
// schedule included, reads back as the view it was rendered from.
func TestRead_ClickHouseRenderedMaterializedViewReadsBack(t *testing.T) {
	c := qt.New(t)
	node := ast.NewCreateMaterializedView("hourly").SetBody("SELECT count() AS c FROM src")
	node.Facets = must.Must(chsource.RefreshFacets("EVERY 2 HOUR RANDOMIZE FOR 10 MINUTE"))
	rendered, err := builtin.RenderSQL(platform.ClickHouse, node)
	c.Assert(err, qt.IsNil)

	refresh, found := readClickHouseRefresh(c, rendered)
	c.Assert(found, qt.IsTrue)
	c.Assert(refresh.Clause(), qt.Equals, "EVERY 2 HOUR RANDOMIZE FOR 10 MINUTE")
}

// readClickHouseStorage reads one materialized view from a ClickHouse schema
// file and returns the storage it states, nil when it states none.
func readClickHouseStorage(c *qt.C, sql string) *chschema.DesiredViewStorage {
	c.Helper()
	database, _, err := readWithOwners([]byte(sql), platform.ClickHouse)
	c.Assert(err, qt.IsNil)
	c.Assert(database.MaterializedViews, qt.HasLen, 1)
	c.Assert(database.MaterializedViews[0].Body, qt.Equals, "SELECT count() AS c FROM src")
	storage, _, err := schemaext.FacetAs[*chschema.DesiredViewStorage](database.MaterializedViews[0].Facets, chschema.ViewStorageKind)
	c.Assert(err, qt.IsNil)
	return storage
}

// TestRead_ClickHouseMaterializedViewTarget_HappyPath reads TO the way the
// server stores it: the view has no table of its own, and its rows go to the
// table TO names. The reader refused TO with "expected 'AS', got 'TO'"
// (stokaro/ptah#7109).
func TestRead_ClickHouseMaterializedViewTarget_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want chschema.ViewTarget
	}{
		{
			name: "a table of the view's database",
			sql:  "CREATE MATERIALIZED VIEW mv TO dst AS SELECT count() AS c FROM src;",
			want: chschema.ViewTarget{Table: "dst"},
		},
		{
			name: "a table of another database, lower case",
			sql:  "CREATE MATERIALIZED VIEW mv to archive.dst AS SELECT count() AS c FROM src;",
			want: chschema.ViewTarget{Schema: "archive", Table: "dst"},
		},
		{
			name: "quoted, as inspect writes it",
			sql:  "CREATE MATERIALIZED VIEW `mv` TO `archive`.`my``dst` AS SELECT count() AS c FROM src;",
			want: chschema.ViewTarget{Schema: "archive", Table: "my`dst"},
		},
		{
			name: "after a refresh schedule",
			sql:  "CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 HOUR TO dst AS SELECT count() AS c FROM src;",
			want: chschema.ViewTarget{Table: "dst"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := readClickHouseStorage(c, test.sql)

			c.Assert(got, qt.DeepEquals, &chschema.DesiredViewStorage{ViewTarget: test.want})
		})
	}
}

// TestRead_ClickHouseMaterializedViewInnerStorage_HappyPath reads ENGINE and
// the clauses after it as the storage of the table the view keeps its rows in,
// a key stated once for both keys, as the server stores it. The storage Ptah
// gives a view by default is a statement like any other: read as none, the file
// would agree with whatever storage a database holds.
func TestRead_ClickHouseMaterializedViewInnerStorage_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want chschema.InnerStorage
	}{
		{
			name: "the default storage",
			sql:  "CREATE MATERIALIZED VIEW mv ENGINE = MergeTree ORDER BY tuple() AS SELECT count() AS c FROM src;",
			want: chschema.DefaultInnerStorage(),
		},
		{
			name: "every clause, lower case and in another order",
			sql: "CREATE MATERIALIZED VIEW mv engine = ReplacingMergeTree(ver) order by (c, d) primary key c partition by toYYYYMM(d) " +
				"sample by c ttl d + INTERVAL 1 DAY settings index_granularity = 4096 AS SELECT count() AS c FROM src;",
			want: chschema.InnerStorage{
				Engine: "ReplacingMergeTree(ver)", OrderBy: "(c, d)", PrimaryKey: "c", PartitionBy: "toYYYYMM(d)",
				SampleBy: "c", TTL: "d + INTERVAL 1 DAY", Settings: "index_granularity = 4096",
			},
		},
		{
			name: "a primary key alone, after a refresh schedule",
			sql:  "CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 HOUR ENGINE ReplicatedMergeTree() PRIMARY KEY c AS SELECT count() AS c FROM src;",
			want: chschema.InnerStorage{Engine: "ReplicatedMergeTree", OrderBy: "c", PrimaryKey: "c"},
		},
		{
			name: "an engine with no key",
			sql:  "CREATE MATERIALIZED VIEW mv ENGINE = Memory AS SELECT count() AS c FROM src;",
			want: chschema.InnerStorage{Engine: "Memory"},
		},
		{
			name: "an engine outside the MergeTree family with a primary key alone",
			sql:  "CREATE MATERIALIZED VIEW mv ENGINE = EmbeddedRocksDB PRIMARY KEY c AS SELECT count() AS c FROM src;",
			want: chschema.InnerStorage{Engine: "EmbeddedRocksDB", PrimaryKey: "c"},
		},
		{
			name: "functions and columns named like the clauses of a statement",
			sql:  "CREATE MATERIALIZED VIEW mv ENGINE = MergeTree ORDER BY c TTL d WHERE empty(name) AND settings = 1 AS SELECT count() AS c FROM src;",
			want: chschema.InnerStorage{Engine: "MergeTree", OrderBy: "c", PrimaryKey: "c", TTL: "d WHERE empty(name) AND settings = 1"},
		},
		{
			name: "a column list, as inspect writes it",
			sql:  "CREATE MATERIALIZED VIEW `mv` (`k` UInt64, `last` SimpleAggregateFunction(max, DateTime)) ENGINE = AggregatingMergeTree ORDER BY k AS SELECT count() AS c FROM src;",
			want: chschema.InnerStorage{
				Columns: "`k` UInt64, `last` SimpleAggregateFunction(max, DateTime)", Engine: "AggregatingMergeTree", OrderBy: "k", PrimaryKey: "k",
			},
		},
		{
			name: "a column list with a comment and an index, after a refresh schedule",
			sql: "CREATE MATERIALIZED VIEW mv REFRESH EVERY 5 HOUR (\n  c Int32 DEFAULT 1 COMMENT 'a, b)', -- the count\n  INDEX i (c) TYPE minmax,\n) " +
				"engine MergeTree ORDER BY c AS SELECT count() AS c FROM src;",
			want: chschema.InnerStorage{
				Columns: "c Int32 DEFAULT 1 COMMENT 'a, b)', \n  INDEX i (c) TYPE minmax", Engine: "MergeTree", OrderBy: "c", PrimaryKey: "c",
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := readClickHouseStorage(c, test.sql)

			c.Assert(got, qt.DeepEquals, &chschema.DesiredViewStorage{Inner: &test.want})
		})
	}
}

// TestRead_ClickHouseMaterializedViewInnerStorage_FailurePath refuses a
// storage clause the server refuses, and the clauses of a view Ptah does not
// model, rather than read the view without them.
func TestRead_ClickHouseMaterializedViewInnerStorage_FailurePath(t *testing.T) {
	tests := []struct {
		name, clause, wantErr string
	}{
		{"a MergeTree engine without a key", "ENGINE = MergeTree", `ENGINE = MergeTree requires ORDER BY; .*`},
		{"POPULATE", "ENGINE = MergeTree ORDER BY c POPULATE", `ClickHouse storage clause: "POPULATE" does not belong after it.*`},
		{"a clause twice", "ENGINE = MergeTree ORDER BY c ORDER BY c", `ClickHouse storage clause: "ORDER BY c" does not belong after it.*`},
		{"a second engine", "ENGINE = MergeTree ORDER BY c ENGINE = Log", `ClickHouse storage clause: "ENGINE = Log" does not belong after it.*`},
		{"no engine", "ENGINE =", `ClickHouse storage clause: it names no engine.*`},
		{"an empty column list", "() ENGINE = Memory", `the column list is empty.*`},
		{"an empty element of a column list", "(c UInt64,, d UInt8) ENGINE = Memory", `the column list has an empty element.*`},
		{"a comma alone", "(,) ENGINE = Memory", `the column list has an empty element.*`},
		{"a primary key in a column list", "(c UInt64, PRIMARY KEY (c)) ENGINE = MergeTree", `the column list states PRIMARY KEY; state it after the engine.*`},
		{"a primary key of a column", "(c UInt64 PRIMARY KEY) ENGINE = MergeTree", `the column list states PRIMARY KEY; state it after the engine.*`},
		{"a column list alone", "(c UInt64)", `a column list is read only in front of ENGINE; .*`},
		{"a column list in front of TO", "(c UInt64) TO dst", `a column list is read only in front of ENGINE; .*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := readWithOwners([]byte("CREATE MATERIALIZED VIEW mv "+test.clause+" AS SELECT count() AS c FROM src;"), platform.ClickHouse)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, `(?s).*materialized view mv: `+test.wantErr)
			c.Assert(database.MaterializedViews, qt.HasLen, 0)
		})
	}
}

// TestRead_ClickHouseMaterializedViewWithoutStorage is the control: a view
// with neither ENGINE nor TO states no storage, so a comparison leaves the
// storage a database holds alone.
func TestRead_ClickHouseMaterializedViewWithoutStorage(t *testing.T) {
	c := qt.New(t)

	got := readClickHouseStorage(c, "CREATE MATERIALIZED VIEW mv AS SELECT count() AS c FROM src;")

	c.Assert(got, qt.IsNil)
}

// TestRead_ClickHouseMaterializedViewTarget_FailurePath refuses what TO
// cannot be read with: a column list after the table, which Ptah does not
// model, a storage clause beside TO, which ClickHouse 26.11 answers with Code:
// 62, you can't declare both 'TO [db].[table]' and 'ENGINE', and a TO that
// names no table.
func TestRead_ClickHouseMaterializedViewTarget_FailurePath(t *testing.T) {
	tests := []struct {
		name, sql, wantErr string
	}{
		{
			name:    "a column list",
			sql:     "CREATE MATERIALIZED VIEW mv TO dst (c UInt64) AS SELECT count() AS c FROM src;",
			wantErr: `(?s).*materialized view mv: "\(c UInt64\)" after TO ` + "`dst`" + ` is not modeled.*`,
		},
		{
			name:    "a storage clause",
			sql:     "CREATE MATERIALIZED VIEW mv TO dst ENGINE = MergeTree ORDER BY tuple() AS SELECT count() AS c FROM src;",
			wantErr: `(?s).*materialized view mv: "ENGINE = MergeTree ORDER BY tuple\(\)" after TO ` + "`dst`" + ` is not modeled.*`,
		},
		{
			name:    "no table",
			sql:     "CREATE MATERIALIZED VIEW mv TO AS SELECT count() AS c FROM src;",
			wantErr: `(?s).*materialized view mv: TO: expected identifier, got EOF.*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := readWithOwners([]byte(test.sql), platform.ClickHouse)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(database.MaterializedViews, qt.HasLen, 0)
		})
	}
}
