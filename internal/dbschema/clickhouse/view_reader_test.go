package clickhouse_test

import (
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"testing"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"
	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/dbschema/clickhouse"
	"ptah.run/internal/dbschema/dbtest"
)

// The table read now names 'MaterializedView' too, inside the subquery that
// subtracts materialized-view storage tables, so the cases are ordered
// most-specific first: the table query is recognized by its engine allowlist
// before the materialized-view query is recognized by the engine equality that
// both statements contain.
func clickHouseViewReaderQuery(
	query string,
	_ []driver.NamedValue,
) (dbtest.QueryResult, error) {
	switch {
	// The columns a view's query gives are the ones its statement below lists.
	case strings.HasPrefix(query, "DESCRIBE TABLE view(SELECT id, name"):
		return dbtest.QueryResult{Columns: []string{"name", "type"}, Rows: [][]driver.Value{{"id", "UInt64"}, {"name", "String"}}}, nil
	case strings.HasPrefix(query, "DESCRIBE TABLE view("):
		return dbtest.QueryResult{Columns: []string{"name", "type"}, Rows: [][]driver.Value{{"c", "UInt64"}}}, nil
	case strings.Contains(query, "FROM system.columns"):
		return dbtest.QueryResult{
			Columns: []string{"table", "name", "type", "default_kind", "default_expression", "position", "comment"},
		}, nil
	case strings.Contains(query, "FROM system.data_skipping_indices"):
		return dbtest.QueryResult{
			Columns: []string{"table", "name", "expr", "type_full", "granularity"},
		}, nil
	case strings.Contains(query, "engine_full, partition_key"):
		return dbtest.QueryResult{Columns: []string{
			"name", "comment", "sorting_key", "primary_key",
			"engine_full", "partition_key", "sampling_key", "create_table_query",
		}}, nil
	case strings.Contains(query, "engine = 'View'"):
		return dbtest.QueryResult{
			Columns: []string{"name", "as_select", "comment", "create_table_query"},
			Rows: [][]driver.Value{{
				"active_users",
				"SELECT id, name FROM analytics.users WHERE active = true",
				"Current active users",
				"CREATE VIEW analytics.active_users (`id` UInt64, `name` String) COMMENT 'Current active users' " +
					"AS SELECT id, name FROM analytics.users WHERE active = true",
			}},
		}, nil
	// The read of which table holds each materialized view's rows. The view
	// keeps them in a storage table the table read does not list.
	case strings.Contains(query, "show_table_uuid_in_table_create_query_if_not_nil"):
		return dbtest.QueryResult{
			Columns: []string{"name", "uuid", "engine", "statement"},
			Rows: [][]driver.Value{{
				"user_counts", "u1", "MaterializedView",
				"CREATE MATERIALIZED VIEW analytics.user_counts UUID 'u1' TO INNER UUID 's1' (`c` UInt64) " +
					"ENGINE = MergeTree ORDER BY tuple() AS SELECT count() AS c FROM analytics.users",
			}},
		}, nil
	// The materialized-view read also selects create_table_query, because the
	// refresh schedule of a refreshable view survives nowhere else
	// (stokaro/ptah#1802). This row is a PLAIN view, so the statement carries
	// no REFRESH clause and the read must report no schedule.
	case strings.Contains(query, "engine = 'MaterializedView'"):
		return dbtest.QueryResult{
			Columns: []string{"name", "as_select", "comment", "create_table_query"},
			Rows: [][]driver.Value{{
				"user_counts",
				"SELECT count() AS c FROM analytics.users",
				"Rolled up per user",
				"CREATE MATERIALIZED VIEW analytics.user_counts (`c` UInt64) " +
					"ENGINE = MergeTree ORDER BY tuple() AS SELECT count() AS c FROM analytics.users",
			}},
		}, nil
	// system.view_refreshes lists the refreshable views and only those. An
	// empty answer is what a database of plain views gives.
	case strings.Contains(query, "FROM system.view_refreshes"):
		return dbtest.QueryResult{Columns: []string{"view"}}, nil
	// A snapshot lists the objects of the database to find the ones the read
	// does not describe. This database holds none.
	case strings.Contains(query, "SELECT name, engine FROM system.tables"):
		return dbtest.QueryResult{Columns: []string{"name", "engine"}}, nil
	// The reader also describes roles and grants now that ClickHouse carries
	// capability.RoleManagement. These tests are about views, so the catalogs
	// answer empty rather than being left to the unexpected-query arm — which
	// would report a view failure for an RBAC statement (stokaro/ptah#1025).
	case strings.Contains(query, "FROM system.functions"):
		return dbtest.QueryResult{Columns: []string{"name", "create_query"}}, nil
	case strings.Contains(query, "FROM system.roles"):
		return dbtest.QueryResult{Columns: []string{"name", "storage"}}, nil
	case strings.Contains(query, "FROM system.role_grants"):
		return dbtest.QueryResult{Columns: []string{"granted_role_name", "role_name", "with_admin_option"}}, nil
	// The server objects beside the databases answer as an account with every
	// privilege sees them on a server that holds none; these tests are not about
	// them.
	case strings.Contains(query, "FROM system.settings_profiles"), strings.Contains(query, "FROM system.settings_profile_elements"):
		return dbtest.QueryResult{Columns: []string{"name"}}, nil
	case strings.Contains(query, "table = 'named_collections'"):
		return dbtest.QueryResult{Columns: []string{"name"}}, nil
	case strings.HasPrefix(query, "CHECK GRANT"):
		return dbtest.QueryResult{Columns: []string{"result"}, Rows: [][]driver.Value{{uint8(1)}}}, nil
	case strings.Contains(query, "FROM system.named_collections"):
		return dbtest.QueryResult{Columns: []string{"name", "source", "create_query", "keys", "digests"}}, nil
	case strings.Contains(query, "FROM system.grants"):
		return dbtest.QueryResult{Columns: []string{
			"grantee", "privilege", "database_name", "table_name", "is_partial_revoke", "grant_option",
		}}, nil
	case strings.Contains(query, "FROM system.row_policies"):
		return dbtest.QueryResult{Columns: []string{
			"short_name", "table", "select_filter", "is_restrictive", "apply_to_all", "apply_to_list", "apply_to_except",
		}}, nil
	case strings.Contains(query, "FROM system.databases"):
		return dbtest.QueryResult{Columns: []string{"engine_full", "comment"}, Rows: [][]driver.Value{{"Atomic", ""}}}, nil
	default:
		return dbtest.QueryResult{}, fmt.Errorf("unexpected query: %s", query)
	}
}

func clickHouseViewReaderFailureQuery(
	query string,
	args []driver.NamedValue,
) (dbtest.QueryResult, error) {
	if strings.Contains(query, "engine = 'View'") {
		return dbtest.QueryResult{}, fmt.Errorf("catalog unavailable")
	}
	return clickHouseViewReaderQuery(query, args)
}

func clickHouseMaterializedViewReaderFailureQuery(
	query string,
	args []driver.NamedValue,
) (dbtest.QueryResult, error) {
	if strings.Contains(query, "engine = 'MaterializedView'") &&
		!strings.Contains(query, "engine_full, partition_key") &&
		!strings.Contains(query, "show_table_uuid_in_table_create_query_if_not_nil") {
		return dbtest.QueryResult{}, fmt.Errorf("catalog unavailable")
	}
	return clickHouseViewReaderQuery(query, args)
}

func TestReaderReadSchema_LoadsPlainViews(t *testing.T) {
	c := qt.New(t)
	db := dbtest.OpenOneConnection(t, clickHouseViewReaderQuery)
	reader := clickhouse.NewClickHouseReader(db.SQL, "analytics")

	schema, err := reader.ReadSchemaContext(t.Context())

	c.Assert(err, qt.IsNil)
	// The catalog reads include checking system.grants for wildcard
	// support and system.tables for objects missing from the first read.
	// The reader lists SQL functions from system.functions, and reads the
	// engine of the database from system.databases.
	// Both views state column types and need a DESCRIBE.
	c.Assert(db.QueryCount(), qt.Equals, 17)
	types, err := schemaext.NewFacets(&chschema.ObservedViewStorage{StoredColumns: "`id` UInt64, `name` String"})
	c.Assert(err, qt.IsNil)
	types, err = types.WithTargetScope(chschema.ViewStorageKind, "clickhouse")
	c.Assert(err, qt.IsNil)
	c.Assert(schema.Views, qt.DeepEquals, []catalog.View{{
		Facets:      types,
		Name:        "active_users",
		Body:        "SELECT id, name FROM users WHERE active = true",
		CheckOption: "NONE",
		Comment:     "Current active users",
	}})
}

// TestReaderReadSchema_LoadsMaterializedViews pins that a materialized view
// arrives as a materialized view and not as a plain view: the two reads differ
// only by the engine they select on, so a reader that answered the wrong query
// would still return the same name and body under the wrong key.
func TestReaderReadSchema_LoadsMaterializedViews(t *testing.T) {
	c := qt.New(t)
	db := dbtest.OpenOneConnection(t, clickHouseViewReaderQuery)
	reader := clickhouse.NewClickHouseReader(db.SQL, "analytics")

	schema, err := reader.ReadSchemaContext(t.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(schema.MatViews, qt.DeepEquals, []catalog.MaterializedView{{
		Name:    "user_counts",
		Body:    "SELECT count() AS c FROM users",
		Comment: "Rolled up per user",
	}})
	c.Assert(schema.Views, qt.HasLen, 1)
	c.Assert(schema.Views[0].Name, qt.Equals, "active_users")
}

func TestReaderReadSchema_MaterializedViewCatalogFailurePath(t *testing.T) {
	c := qt.New(t)
	db := dbtest.OpenOneConnection(t, clickHouseMaterializedViewReaderFailureQuery)
	reader := clickhouse.NewClickHouseReader(db.SQL, "analytics")

	schema, err := reader.ReadSchemaContext(t.Context())

	c.Assert(err, qt.ErrorMatches, `clickhouse: read materialized views: catalog unavailable`)
	c.Assert(schema, qt.IsNil)
}

func TestReaderReadSchema_ViewCatalogFailurePath(t *testing.T) {
	c := qt.New(t)
	db := dbtest.OpenOneConnection(t, clickHouseViewReaderFailureQuery)
	reader := clickhouse.NewClickHouseReader(db.SQL, "analytics")

	schema, err := reader.ReadSchemaContext(t.Context())

	c.Assert(err, qt.ErrorMatches, `clickhouse: read views: catalog unavailable`)
	c.Assert(schema, qt.IsNil)
}

// clickHouseRefreshableViewReaderQuery answers with one refreshable
// materialized view and one whose statement carries a REFRESH clause while the
// server does not list it as refreshable.
//
// The second row is the one worth having. A statement is not the authority on
// whether a view is scheduled -- system.view_refreshes is -- and a reader that
// trusted the text alone would report a schedule for a view that has none, then
// plan a change to an object that is already right (stokaro/ptah#1802).
func clickHouseRefreshableViewReaderQuery(
	query string,
	args []driver.NamedValue,
) (dbtest.QueryResult, error) {
	switch {
	// The table read must be matched BEFORE the materialized-view arm. Its
	// query excludes a materialized view's inner storage by name, and that
	// subquery contains `engine = 'MaterializedView'` -- so a substring match on
	// that alone answered the TABLE read with a view's columns. It went
	// unnoticed because the two column counts happened to agree; they stopped
	// agreeing the moment the table read asked for one more (stokaro/ptah#2198).
	case strings.Contains(query, "engine_full, partition_key"):
		return clickHouseViewReaderQuery(query, args)
	case strings.Contains(query, "FROM system.view_refreshes"):
		return dbtest.QueryResult{
			Columns: []string{"view"},
			Rows:    [][]driver.Value{{"scheduled"}},
		}, nil
	case strings.Contains(query, "engine = 'MaterializedView'"):
		return dbtest.QueryResult{
			Columns: []string{"name", "as_select", "comment", "create_table_query"},
			Rows: [][]driver.Value{
				{
					"scheduled",
					"SELECT count() AS c FROM analytics.users",
					"",
					"CREATE MATERIALIZED VIEW analytics.scheduled REFRESH EVERY 1 HOUR " +
						"(`c` UInt64) ENGINE = MergeTree AS SELECT count() AS c FROM analytics.users",
				},
				{
					"unlisted",
					"SELECT count() AS c FROM analytics.users",
					"",
					"CREATE MATERIALIZED VIEW analytics.unlisted REFRESH EVERY 2 HOUR " +
						"(`c` UInt64) ENGINE = MergeTree AS SELECT count() AS c FROM analytics.users",
				},
			},
		}, nil
	default:
		return clickHouseViewReaderQuery(query, args)
	}
}

// TestReaderReadSchema_ReadsAScheduleOnlyForAViewTheServerSchedules pins the
// gate: the catalog of refreshable views decides, and the statement supplies
// the schedule, as the ClickHouse owner's observation, for the ones it names.
// Both views have a known schedule, the second a known absence.
func TestReaderReadSchema_ReadsAScheduleOnlyForAViewTheServerSchedules(t *testing.T) {
	c := qt.New(t)
	db := dbtest.OpenOneConnection(t, clickHouseRefreshableViewReaderQuery)
	reader := clickhouse.NewClickHouseReader(db.SQL, "analytics")

	schema, err := reader.ReadSchemaContext(t.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(schema.MatViews, qt.HasLen, 2)
	byName := make(map[string]catalog.MaterializedView, len(schema.MatViews))
	for _, view := range schema.MatViews {
		byName[view.Name] = view
	}
	schedule, found, err := schemaext.FacetAs[*chschema.ObservedRefresh](byName["scheduled"].Facets, chschema.RefreshKind)
	c.Assert(err, qt.IsNil)
	c.Assert(found, qt.IsTrue)
	c.Assert(schedule.Clause(), qt.Equals, "EVERY 1 HOUR")
	c.Assert(byName["scheduled"].Facets.TargetScope(chschema.RefreshKind), qt.DeepEquals, []string{"clickhouse"})
	// Listed by no catalog, so it has no schedule whatever its statement says.
	c.Assert(byName["unlisted"].Facets.Kinds(), qt.Not(qt.Contains), chschema.RefreshKind)
	for _, name := range []string{"scheduled", "unlisted"} {
		c.Assert(schema.FeatureCoverage.Lookup(chschema.RefreshKind, matViewSubject(name)).State, qt.Equals, schemaext.Complete)
	}
}

func matViewSubject(name string) objectidentity.ID {
	return objectidentity.NewBuilder(identifier.ForDialect("clickhouse")).SchemaScopedParts(objectidentity.KindMatView, "", name)
}

// unreadableRefreshQuery lists a refreshable view whose stored statement has a
// REFRESH clause this reader cannot read.
func unreadableRefreshQuery(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
	switch {
	case strings.Contains(query, "engine_full, partition_key"):
		return clickHouseViewReaderQuery(query, args)
	case strings.Contains(query, "FROM system.view_refreshes"):
		return dbtest.QueryResult{Columns: []string{"view"}, Rows: [][]driver.Value{{"scheduled"}}}, nil
	case strings.Contains(query, "engine = 'MaterializedView'"):
		return dbtest.QueryResult{
			Columns: []string{"name", "as_select", "comment", "create_table_query"},
			Rows: [][]driver.Value{{"scheduled", "SELECT 1", "",
				"CREATE MATERIALIZED VIEW analytics.scheduled REFRESH EVERY FORTNIGHT (`c` UInt64) ENGINE = MergeTree AS SELECT 1"}},
		}, nil
	default:
		return clickHouseViewReaderQuery(query, args)
	}
}

// A refreshable view whose schedule this reader cannot read keeps no
// observation, and its schedule is reported unknown rather than absent: read
// as absent, it would plan a replacement that drops the view's rows.
func TestReaderReadSchema_AnUnreadableScheduleIsUnknown(t *testing.T) {
	c := qt.New(t)
	db := dbtest.OpenOneConnection(t, unreadableRefreshQuery)

	schema, err := clickhouse.NewClickHouseReader(db.SQL, "analytics").ReadSchemaContext(t.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(schema.MatViews, qt.HasLen, 1)
	c.Assert(schema.MatViews[0].Facets.Kinds(), qt.Not(qt.Contains), chschema.RefreshKind)
	knowledge := schema.FeatureCoverage.Lookup(chschema.RefreshKind, matViewSubject("scheduled"))
	c.Assert(knowledge.State, qt.Equals, schemaext.Unrepresentable)
	c.Assert(knowledge.Reason, qt.Contains, "could not be read")
}

// errViewRefreshes is a failed read of system.view_refreshes that says nothing
// about privileges.
var errViewRefreshes = errors.New("connection reset")

// refreshCatalogQuery answers system.view_refreshes with failure.
func refreshCatalogQuery(failure error) dbtest.QueryHandler {
	return func(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
		if strings.Contains(query, "FROM system.view_refreshes") {
			return dbtest.QueryResult{}, failure
		}
		return clickHouseViewReaderQuery(query, args)
	}
}

// An account that may not read system.view_refreshes still reads the schema.
// Which views refresh on a schedule is then unknown, so each view's schedule
// is uninspected: never absent, which would plan a replacement of a view that
// does refresh, and never a failed read of a schema that may hold no
// refreshable view at all (stokaro/ptah#4278). The reason says which answer
// the server gave: a refusal of the account, which a grant lifts, or a server
// without the table, which no grant does.
func TestReaderReadSchema_AnUnreadableRefreshCatalogLeavesSchedulesUninspected(t *testing.T) {
	for _, test := range []struct {
		name       string
		failure    error
		wantReason string
	}{
		{"access denied", &clickhousedriver.Exception{Code: 497, Name: "ACCESS_DENIED", Message: "lowpriv: Not enough privileges."},
			"the account may not read system.view_refreshes, so which views refresh on a schedule is unknown"},
		{"unknown table", &clickhousedriver.Exception{Code: 60, Name: "UNKNOWN_TABLE", Message: "Table system.view_refreshes does not exist."},
			"the server has no system.view_refreshes table, so which views refresh on a schedule is unknown"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.OpenOneConnection(t, refreshCatalogQuery(test.failure))

			schema, err := clickhouse.NewClickHouseReader(db.SQL, "analytics").ReadSchemaContext(t.Context())

			c.Assert(err, qt.IsNil)
			c.Assert(schema.MatViews, qt.HasLen, 1)
			c.Assert(schema.MatViews[0].Facets.IsZero(), qt.IsTrue)
			knowledge := schema.FeatureCoverage.Lookup(chschema.RefreshKind, matViewSubject("user_counts"))
			c.Assert(knowledge.State, qt.Equals, schemaext.Uninspected)
			c.Assert(knowledge.Reason, qt.Equals, test.wantReason)
		})
	}
}

// A schema without materialized views does not ask for their schedules, so an
// account that may not read the catalog of them reads it unchanged.
func TestReaderReadSchema_NoMaterializedViewsNeedNoRefreshCatalog(t *testing.T) {
	c := qt.New(t)
	db := dbtest.OpenOneConnection(t, noMaterializedViewsQuery)

	schema, err := clickhouse.NewClickHouseReader(db.SQL, "analytics").ReadSchemaContext(t.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(schema.MatViews, qt.HasLen, 0)
}

// noMaterializedViewsQuery answers a database without materialized views, and
// fails a read of system.view_refreshes.
func noMaterializedViewsQuery(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
	switch {
	case strings.Contains(query, "FROM system.view_refreshes"):
		return dbtest.QueryResult{}, errViewRefreshes
	case strings.Contains(query, "engine = 'MaterializedView'"):
		return dbtest.QueryResult{Columns: []string{"name", "as_select", "comment", "create_table_query"}}, nil
	default:
		return clickHouseViewReaderQuery(query, args)
	}
}

// Any other failure to read system.view_refreshes fails the read: answered
// with an empty set, every schedule would read as absent and plan replacements
// that drop the views' rows.
func TestReaderReadSchema_AFailedRefreshCatalogRead_FailurePath(t *testing.T) {
	c := qt.New(t)
	db := dbtest.OpenOneConnection(t, refreshCatalogQuery(errViewRefreshes))

	schema, err := clickhouse.NewClickHouseReader(db.SQL, "analytics").ReadSchemaContext(t.Context())

	c.Assert(err, qt.ErrorIs, errViewRefreshes)
	c.Assert(schema, qt.IsNil)
}

func TestReaderReadSchema_ReadsTypedViews(t *testing.T) {
	c := qt.New(t)
	db := dbtest.OpenOneConnection(t, typedViewsQuery)
	schema, err := clickhouse.NewClickHouseReader(db.SQL, "analytics").ReadSchemaContext(t.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(schema.Views, qt.HasLen, 2)
	c.Assert(schema.Views[0].Facets.Kinds(), qt.DeepEquals, []schemaext.Kind{chschema.ViewStorageKind})
	same, found, err := schemaext.FacetAs[*chschema.ObservedViewStorage](schema.Views[1].Facets, chschema.ViewStorageKind)
	c.Assert(err, qt.IsNil)
	c.Assert(found, qt.IsTrue)
	c.Assert(same.StoredColumns, qt.Equals, "c UInt64")
	c.Assert(same.PlainColumns, qt.Equals, "")
	list, err := same.Desired()
	c.Assert(err, qt.IsNil)
	c.Assert(chschema.ValidateDesiredViewStorage(list), qt.IsNil)
	c.Assert(list.PlainColumns, qt.Equals, "c UInt64")
	c.Assert(schema.MatViews, qt.HasLen, 1)
	storage, _, err := schemaext.FacetAs[*chschema.ObservedViewStorage](schema.MatViews[0].Facets, chschema.ViewStorageKind)
	c.Assert(err, qt.IsNil)
	c.Assert(storage, qt.IsNotNil)
	c.Assert(storage.Inner.Columns, qt.Equals, "c UInt64")
}
func typedViewsQuery(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
	switch {
	case strings.Contains(query, "show_table_uuid_in_table_create_query_if_not_nil"):
		return storageQuery("analytics", withUUID(cleanupRow("mv", "MaterializedView", "CREATE MATERIALIZED VIEW analytics.mv REFRESH EVERY 1 YEAR APPEND (c UInt64) ENGINE = MergeTree ORDER BY c AS SELECT toUInt64(count()) AS c FROM analytics.mv"), "u-mv"), withUUID(cleanupRow(".inner_id.u-mv", "MergeTree", "CREATE TABLE analytics.`.inner_id.u-mv` (c UInt64) ENGINE = MergeTree ORDER BY c"), "t-mv")).result, nil
	case strings.Contains(query, "engine_full, partition_key"):
		return clickHouseViewReaderQuery(query, args)
	case strings.Contains(query, "FROM system.view_refreshes"):
		return dbtest.QueryResult{Columns: []string{"view"}, Rows: [][]driver.Value{{"mv"}}}, nil
	case strings.Contains(query, "engine = 'View'"):
		return dbtest.QueryResult{Columns: []string{"name", "as_select", "comment", "create_table_query"}, Rows: [][]driver.Value{
			{"pv", "SELECT c FROM analytics.src", "", "CREATE VIEW analytics.pv (c UInt128) AS SELECT c FROM analytics.src"},
			{"same", "SELECT c FROM analytics.src", "", "CREATE VIEW analytics.same (c UInt64) AS SELECT c FROM analytics.src"},
		}}, nil
	case strings.Contains(query, "engine = 'MaterializedView'"):
		return dbtest.QueryResult{Columns: []string{"name", "as_select", "comment", "create_table_query"}, Rows: [][]driver.Value{
			{"mv", "SELECT toUInt64(count()) AS c FROM analytics.mv", "", "CREATE MATERIALIZED VIEW analytics.mv REFRESH EVERY 1 YEAR APPEND (c UInt64) ENGINE = MergeTree ORDER BY c AS SELECT toUInt64(count()) AS c FROM analytics.mv"},
		}}, nil
	}
	return clickHouseViewReaderQuery(query, args)
}
