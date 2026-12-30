package clickhouse_test

import (
	"database/sql/driver"
	"strings"
	"testing"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"
	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/chviewstorage"
	"ptah.run/internal/dbschema/clickhouse"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/readscope"
	"ptah.run/migration/generator"
	"ptah.run/migration/schemadiff"
)

// accessCatalogRefused answers the reader's queries for a MergeTree table,
// and a read of system.roles, system.grants or system.role_grants with code
// 497, which a user whose grants name only its database meets on 24.10 and
// 26.11.
func accessCatalogRefused(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
	for _, table := range []string{"system.roles", "system.grants", "system.role_grants"} {
		if strings.Contains(query, "FROM "+table) {
			return dbtest.QueryResult{}, &clickhousedriver.Exception{Code: 497, Message: "Not enough privileges"}
		}
	}
	return settingsReaderQuery("MergeTree ORDER BY id")(query, args)
}

// A read written as a snapshot refuses a part the server would not let the
// account read, naming the part, the reason and the tables to grant SELECT
// on.
func TestSnapshotReadRefusesWhatTheAccountMayNotRead_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		handler dbtest.QueryHandler
		wantErr string
	}{
		{
			name:    "skipping indexes",
			handler: skippingIndexCatalogFails(&clickhousedriver.Exception{Code: 497, Message: "Not enough privileges"}),
			wantErr: `clickhouse: a snapshot of the database would leave out what the read could not establish: ` +
				`the skipping indexes \(the account may not read system.data_skipping_indices, so the skipping indexes are unknown; ` +
				`grant SELECT on system.data_skipping_indices to the connection's user\)`,
		},
		{
			name:    "roles and grants",
			handler: accessCatalogRefused,
			wantErr: `clickhouse: a snapshot of the database would leave out what the read could not establish: ` +
				`the roles, their grants and their memberships \(the account may not read the access catalog; ` +
				`grant SELECT on system.grants, system.roles and system.role_grants to the connection's user\)`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.OpenOneConnection(t, test.handler)
			reader := clickhouse.NewClickHouseReaderWithCapabilities(db.SQL, "analytics", "",
				capability.ClickHouse24().With(capability.RoleManagement, true))

			schema, err := reader.ReadSchemaContext(readscope.Snapshot(t.Context()))

			c.Assert(err, qt.ErrorIs, readscope.ErrSnapshotIncomplete)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(schema, qt.IsNil)
		})
	}
}

// A snapshot read refuses the parts a read leaves unknown with no refusal of
// the access catalog: the refresh schedules of a database holding a
// materialized view, when the account may not read system.view_refreshes or
// the server has no such table, and the row policies a selection leaves out,
// which no caller sets beside the snapshot mark and which would leave the
// policies out of the file.
func TestSnapshotReadRefusesWhatTheReadLeftUnknown_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		handler dbtest.QueryHandler
		without []readscope.Kind
		wantErr string
	}{
		{
			name:    "refresh schedules the account may not read",
			handler: refreshCatalogQuery(&clickhousedriver.Exception{Code: 497, Message: "Not enough privileges"}),
			wantErr: `clickhouse: a snapshot of the database would leave out what the read could not establish: ` +
				`the refresh schedules of materialized views user_counts \(the account may not read system.view_refreshes, ` +
				`so which views refresh on a schedule is unknown; grant SELECT on system.view_refreshes to the connection's user\)`,
		},
		{
			name:    "refresh schedules of a server without the table",
			handler: refreshCatalogQuery(&clickhousedriver.Exception{Code: 60, Message: "Unknown table"}),
			wantErr: `clickhouse: a snapshot of the database would leave out what the read could not establish: ` +
				`the refresh schedules of materialized views user_counts \(the server has no system.view_refreshes table, ` +
				`so which views refresh on a schedule is unknown\)`,
		},
		{
			name:    "row policies a selection leaves out",
			handler: settingsReaderQuery("MergeTree ORDER BY id"),
			without: []readscope.Kind{readscope.Owned(chschema.RowPolicyKind)},
			wantErr: `clickhouse: a snapshot of the database would leave out what the read could not establish: ` +
				`the row policies \(the run's selection leaves row policies out\)`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.OpenOneConnection(t, test.handler)
			ctx := readscope.Without(readscope.Snapshot(t.Context()), test.without...)

			schema, err := clickhouse.NewClickHouseReader(db.SQL, "analytics").ReadSchemaContext(ctx)

			c.Assert(err, qt.ErrorIs, readscope.ErrSnapshotIncomplete)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(schema, qt.IsNil)
		})
	}
}

// unreadableViewStorage answers the reader's queries for a database whose
// materialized view user_counts has a stored statement with neither ENGINE nor
// TO, a form no server Ptah tests writes, and which lists objects.
func unreadableViewStorage(objects ...[]driver.Value) dbtest.QueryHandler {
	statement := "CREATE MATERIALIZED VIEW analytics.user_counts (`c` UInt64) " +
		"AS SELECT count() AS c FROM analytics.users"
	return func(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
		switch {
		case strings.Contains(query, "SELECT name, engine FROM system.tables"):
			return dbtest.QueryResult{Columns: []string{"name", "engine"}, Rows: objects}, nil
		case strings.Contains(query, "engine_full, partition_key"):
			return clickHouseViewReaderQuery(query, args)
		case strings.Contains(query, "engine = 'MaterializedView'"):
			return dbtest.QueryResult{Columns: []string{"name", "as_select", "comment", "create_table_query"}, Rows: [][]driver.Value{
				{"user_counts", "SELECT count() AS c FROM analytics.users", "", statement},
			}}, nil
		}
		return clickHouseViewReaderQuery(query, args)
	}
}

// unmodeledObjectsQuery answers the reader's queries for a database that
// holds, beside a view and a MergeTree table the read describes, a dictionary
// and a Kafka table, which it does not.
func unmodeledObjectsQuery(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
	if strings.Contains(query, "SELECT name, engine FROM system.tables") {
		return dbtest.QueryResult{Columns: []string{"name", "engine"}, Rows: [][]driver.Value{
			{"active_users", "View"}, {"d", "Dictionary"}, {"events", "MergeTree"}, {"k", "Kafka"},
		}}, nil
	}
	return settingsReaderQuery("MergeTree ORDER BY id")(query, args)
}

// A dictionary and a table that reads it both report the Dictionary engine.
// Only the detailed read sees the CREATE statement that tells them apart.
func dictionaryObjectsQuery(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
	if strings.Contains(query, "SELECT name, engine FROM system.tables") {
		return dbtest.QueryResult{Columns: []string{"name", "engine"}, Rows: [][]driver.Value{
			{"d", "Dictionary"}, {"t", "Dictionary"},
		}}, nil
	}
	return tablesOf(
		[]driver.Value{"d", "", "", "", "", "", "", "CREATE DICTIONARY analytics.d (id UInt64) PRIMARY KEY id SOURCE(NULL()) LAYOUT(FLAT())"},
		engineRow("t", "Dictionary(analytics.d)"),
	)(query, args)
}

// A snapshot read refuses an object the database holds in a form Ptah does
// not model, and one it does not model at all, naming each: written from the
// read, the file would create the view with Ptah's storage and leave the
// dictionary out, which is not the database the replay built.
func TestSnapshotReadRefusesWhatPtahDoesNotModel_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		handler dbtest.QueryHandler
		wantErr string
	}{
		{
			name:    "the storage of a materialized view",
			handler: unreadableViewStorage(),
			wantErr: `clickhouse: a snapshot of the database would leave out what the read could not establish: ` +
				`the storage of materialized view user_counts \(the storage clause of the stored CREATE statement could not be read\)`,
		},
		{
			name:    "the security clause of a view",
			handler: securedViewsQuery("SQL SECURITY OWNER "),
			wantErr: `clickhouse: a snapshot of the database would leave out what the read could not establish: ` +
				`the security clause of view user_counts \(.* mode "OWNER" .*\) and the security clause of view active_users \(.*\)`,
		},
		{
			name:    "a dictionary and a table that reads it",
			handler: dictionaryObjectsQuery,
			wantErr: `clickhouse: a snapshot of the database would leave out what the read could not establish: ` +
				`the dictionary d \(the source or clauses are outside the supported dictionary grammar\) and the object t \(Ptah does not read a table of the engine Dictionary\)`,
		},
		{
			name:    "a dictionary and an object of an engine the read leaves out",
			handler: unmodeledObjectsQuery,
			wantErr: `clickhouse: a snapshot of the database would leave out what the read could not establish: ` +
				`the dictionary d \(the source or clauses are outside the supported dictionary grammar\) and the object k \(Ptah does not model the Kafka engine\)`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.OpenOneConnection(t, test.handler)

			schema, err := clickhouse.NewClickHouseReader(db.SQL, "analytics").ReadSchemaContext(readscope.Snapshot(t.Context()))

			c.Assert(err, qt.ErrorIs, readscope.ErrSnapshotIncomplete)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(schema, qt.IsNil)
		})
	}
}

// A read that is not a snapshot keeps the view and records its storage as a
// form the read could not describe, which a comparison treats as undecided.
func TestReadWithoutSnapshotKeepsAViewStorageItCannotRead_HappyPath(t *testing.T) {
	c := qt.New(t)
	db := dbtest.OpenOneConnection(t, unreadableViewStorage())
	view := objectidentity.NewBuilder(identifier.ForDialect("clickhouse")).SchemaScopedParts(objectidentity.KindMatView, "", "user_counts")

	schema, err := clickhouse.NewClickHouseReader(db.SQL, "analytics").ReadSchemaContext(t.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(schema.MatViews, qt.HasLen, 1)
	c.Assert(schema.FeatureCoverage.Lookup(chschema.ViewStorageKind, view).State, qt.Equals, schemaext.Unrepresentable)
}

// The same refusals without the snapshot mark leave the read whole and say
// what it could not inspect, which a comparison treats as undecided.
func TestReadWithoutSnapshotReportsWhatTheAccountMayNotRead_HappyPath(t *testing.T) {
	tests := []struct {
		name        string
		handler     dbtest.QueryHandler
		wantIndexes int
		wantRoles   bool
	}{
		{name: "skipping indexes", handler: skippingIndexCatalogFails(&clickhousedriver.Exception{Code: 497, Message: "Not enough privileges"}), wantRoles: true},
		{name: "roles and grants", handler: accessCatalogRefused, wantRoles: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.OpenOneConnection(t, test.handler)
			reader := clickhouse.NewClickHouseReaderWithCapabilities(db.SQL, "analytics", "",
				capability.ClickHouse24().With(capability.RoleManagement, true))

			schema, err := reader.ReadSchemaContext(readscope.Authored(t.Context()))

			c.Assert(err, qt.IsNil)
			c.Assert(schema.Indexes, qt.HasLen, test.wantIndexes)
			c.Assert(schema.NotDescribed.Describes(coverage.Role), qt.Equals, test.wantRoles)
		})
	}
}

// A read that established every part passes as a snapshot: the table
// settings claim about tables the read did not return is not a part.
func TestSnapshotReadKeepsACompleteRead_HappyPath(t *testing.T) {
	c := qt.New(t)
	db := dbtest.OpenOneConnection(t, settingsReaderQuery("MergeTree ORDER BY id"))

	schema, err := clickhouse.NewClickHouseReader(db.SQL, "analytics").ReadSchemaContext(readscope.Snapshot(t.Context()))

	c.Assert(err, qt.IsNil)
	c.Assert(schema.Tables, qt.HasLen, 1)
}

// refreshedFromElsewhere answers the reader's queries for a database in which a
// view of another database, the one system.view_refreshes lists, writes the
// tables of a refresh, with a table beside them whose name holds the UUID of no
// view.
func refreshedFromElsewhere(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
	const view = "6c1d4d56-0f5c-4b8e-9a51-2f0e3c1b7a10"
	names := []string{
		".tmp.inner_id." + view,
		".tmp.inner_id.00000000-1111-2222-3333-444444444444",
		chviewstorage.ReplacePrefix("analytics", ".tmp.inner_id."+view) + "00ff",
	}
	switch {
	case strings.Contains(query, "FROM system.view_refreshes") && strings.Contains(query, "database != ?"):
		return dbtest.QueryResult{Columns: []string{"uuid"}, Rows: [][]driver.Value{{view}}}, nil
	case strings.Contains(query, "SELECT name, comment, sorting_key"):
		result := dbtest.QueryResult{Columns: []string{"name", "comment", "sorting_key", "primary_key", "engine_full", "partition_key", "sampling_key", "create_table_query"}}
		for _, name := range names {
			result.Rows = append(result.Rows, []driver.Value{name, "", "c", "c", "MergeTree ORDER BY c", "", "",
				"CREATE TABLE analytics.`" + name + "` (`c` UInt64) ENGINE = MergeTree ORDER BY c"})
		}
		return result, nil
	}
	return clickHouseViewReaderQuery(query, args)
}

// A refresh writes its tables beside the target of the view, so a read of the
// target's database meets tables of a view it does not hold. They belong to
// that view, and a table that only looks like one is a table of the database.
func TestReadLeavesOutTheTablesAViewOfAnotherDatabaseWrites(t *testing.T) {
	c := qt.New(t)
	db := dbtest.OpenOneConnection(t, refreshedFromElsewhere)

	schema, err := clickhouse.NewClickHouseReader(db.SQL, "analytics").ReadSchemaContext(t.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(schema.Tables, qt.HasLen, 1)
	c.Assert(schema.Tables[0].Name, qt.Equals, ".tmp.inner_id.00000000-1111-2222-3333-444444444444")
}

// innerStorageTables answers the reader's queries for a database whose
// materialized view user_counts keeps its rows, with the storage Ptah writes,
// in the table the server names .inner_id.<storage UUID>, and whose refresh
// writes the table .tmp.inner_id.<view UUID>. system.tables lists both
// beside the view, and the table read returns neither.
func innerStorageTables(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
	return viewOwnedTables(query, args, []int{0, 1, 2})
}

// refreshAfterTheStorageRead is [innerStorageTables] for a refresh that
// creates its table between the two listings: the view storage read does not
// list .tmp.inner_id.<view UUID>, and the listing of every object after it
// does.
func refreshAfterTheStorageRead(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
	return viewOwnedTables(query, args, []int{0, 2})
}

// viewOwnedTables answers for [innerStorageTables]; storageListed holds the
// positions in objects of the rows the view storage read lists: the inner
// storage table, the refresh table and the view.
func viewOwnedTables(query string, args []driver.NamedValue, storageListed []int) (dbtest.QueryResult, error) {
	const view, storage = "6c1d4d56-0f5c-4b8e-9a51-2f0e3c1b7a10", "9f2e8a7b-3c4d-4e5f-8a9b-0c1d2e3f4a5b"
	statement := "CREATE MATERIALIZED VIEW analytics.user_counts UUID '" + view + "' TO INNER UUID '" + storage +
		"' (`c` UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192 AS SELECT count() AS c FROM analytics.users"
	objects := [][]driver.Value{
		{".inner_id." + storage, storage, "MergeTree", "CREATE TABLE analytics.`.inner_id." + storage + "` (`c` UInt64) ENGINE = MergeTree ORDER BY tuple()"},
		{".tmp.inner_id." + view, "00000000-0000-0000-0000-000000000000", "MergeTree", "CREATE TABLE analytics.`.tmp.inner_id." + view + "` (`c` UInt64) ENGINE = MergeTree ORDER BY tuple()"},
		{"user_counts", view, "MaterializedView", statement},
	}
	switch {
	case strings.Contains(query, "toString(uuid)"):
		storage := make([][]driver.Value, 0, len(storageListed))
		for _, at := range storageListed {
			storage = append(storage, objects[at])
		}
		return dbtest.QueryResult{Columns: []string{"name", "uuid", "engine", "create_table_query"}, Rows: storage}, nil
	case strings.Contains(query, "SELECT name, engine FROM system.tables"):
		listed := make([][]driver.Value, 0, len(objects))
		for _, object := range objects {
			listed = append(listed, []driver.Value{object[0], object[2]})
		}
		return dbtest.QueryResult{Columns: []string{"name", "engine"}, Rows: listed}, nil
	case strings.Contains(query, "engine = 'MaterializedView'"):
		return dbtest.QueryResult{Columns: []string{"name", "as_select", "comment", "create_table_query"}, Rows: [][]driver.Value{
			{"user_counts", "SELECT count() AS c FROM analytics.users", "", statement},
		}}, nil
	}
	return clickHouseViewReaderQuery(query, args)
}

// A snapshot read subtracts the storage of a materialized view and the table
// its refresh writes from the objects it lists: both belong to the view, which
// the read describes, so neither is an object Ptah does not model. The
// refresh table is subtracted by the name the view's UUID gives it, so a
// refresh that creates the table after the view storage read and before the
// listing is subtracted too.
func TestSnapshotReadKeepsTheTablesAViewOwns_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		answers func(string, []driver.NamedValue) (dbtest.QueryResult, error)
	}{
		{name: "both listings hold the refresh table", answers: innerStorageTables},
		{name: "only the later listing holds it", answers: refreshAfterTheStorageRead},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.OpenOneConnection(t, test.answers)

			schema, err := clickhouse.NewClickHouseReader(db.SQL, "analytics").ReadSchemaContext(readscope.Snapshot(t.Context()))

			c.Assert(err, qt.IsNil)
			c.Assert(schema.MatViews, qt.HasLen, 1)
		})
	}
}

func TestOrdinaryClickHouseReadRecordsUnsupportedLiveTables(t *testing.T) {
	c := qt.New(t)
	db := dbtest.OpenOneConnection(t, unmodeledObjectsQuery)
	reader := clickhouse.NewClickHouseReader(db.SQL, "analytics")

	schema, err := reader.ReadSchemaContext(t.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(schema.UnreadTables, qt.HasLen, 1)
	c.Assert(schema.UnreadTables[0].Identity.Name.Source, qt.Equals, "k")
	c.Assert(schema.UnreadTables[0].Reason, qt.Contains, "Kafka")
	runtime, err := builtin.New()
	c.Assert(err, qt.IsNil)
	desired := &schemamodel.Database{Tables: []schemamodel.Table{{Name: "k", StructName: "Queue"}}}
	semantics := identifier.ForDialect("clickhouse")
	semantics.DefaultSchema = "analytics"
	_, err = schemadiff.CompareWithDatabaseInfo(t.Context(), desired, schema,
		catalog.ServerInfo{Schema: "analytics", Dialect: "clickhouse", Capabilities: capability.ForDialect("clickhouse"), IdentifierSemantics: semantics}, nil, runtime)
	c.Assert(err, qt.ErrorMatches, ".*table.*k.*Kafka.*")
}

// A real read can keep the view for comparison but cannot reproduce a query
// containing a catalog-redacted literal in a snapshot or rollback.
func TestRedactedViewDefinitionNeedsManualRollback(t *testing.T) {
	c := qt.New(t)
	db := dbtest.OpenOneConnection(t, redactedViewQuery("SELECT encrypt('aes-128-ecb', '[HIDDEN]') AS c"))
	reader := clickhouse.NewClickHouseReader(db.SQL, "analytics")
	current, err := reader.ReadSchemaContext(t.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(current.Views, qt.HasLen, 1)
	c.Assert(current.UnmodeledObjects, qt.HasLen, 1)
	c.Assert(current.UnmodeledObjects[0].DefinitionIncomplete, qt.IsTrue)

	runtime, err := builtin.New()
	c.Assert(err, qt.IsNil)
	desired := &schemamodel.Database{}
	diff, err := schemadiff.CompareWithDialect(t.Context(), desired, current, "clickhouse", runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(diff.ViewsRemoved, qt.HasLen, 1)
	plan, err := generator.PlanBidirectionalSchemaDiff(t.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Dialect: "clickhouse", Diff: diff, DesiredSchema: desired, CurrentSchema: current,
	})
	c.Assert(err, qt.IsNil)
	down, err := builtin.RenderSQL("clickhouse", plan.Reverse.Nodes...)
	c.Assert(err, qt.IsNil)
	c.Assert(down, qt.Contains, "this rollback does not create again view redacted_view")
	c.Assert(down, qt.Not(qt.Contains), "[HIDDEN]")
	c.Assert(down, qt.Not(qt.Contains), "CREATE VIEW")
}

func TestRedactedViewDefinitionBlocksSnapshot_FailurePath(t *testing.T) {
	c := qt.New(t)
	db := dbtest.OpenOneConnection(t, redactedViewQuery("SELECT encrypt('aes-128-ecb', '[HIDDEN]') AS c"))
	reader := clickhouse.NewClickHouseReader(db.SQL, "analytics")

	schema, err := reader.ReadSchemaContext(readscope.Snapshot(t.Context()))

	c.Assert(schema, qt.IsNil)
	c.Assert(err, qt.ErrorMatches, ".*view redacted_view: the arguments of encrypt.*")
}

func TestViewWithOrdinaryHiddenTextAllowsSnapshot(t *testing.T) {
	c := qt.New(t)
	const body = "SELECT '[HIDDEN]' AS c"
	db := dbtest.OpenOneConnection(t, redactedViewQuery(body))
	reader := clickhouse.NewClickHouseReader(db.SQL, "analytics")

	schema, err := reader.ReadSchemaContext(readscope.Snapshot(t.Context()))

	c.Assert(err, qt.IsNil)
	c.Assert(schema.UnmodeledObjects, qt.HasLen, 0)
	c.Assert(schema.Views, qt.HasLen, 1)
	c.Assert(schema.Views[0].Body, qt.Equals, body)
}

func redactedViewQuery(body string) dbtest.QueryHandler {
	return func(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
		switch {
		case strings.Contains(query, "AND engine = 'View'"):
			return dbtest.QueryResult{Columns: []string{"name", "as_select", "comment", "create_table_query"},
				Rows: [][]driver.Value{{"redacted_view", body, "", "CREATE VIEW analytics.redacted_view (`c` String) AS " + body}}}, nil
		case strings.Contains(query, "show_table_uuid_in_table_create_query_if_not_nil"):
			return dbtest.QueryResult{Columns: []string{"name", "uuid", "engine", "statement"}}, nil
		case strings.Contains(query, "AND engine = 'MaterializedView'"):
			return dbtest.QueryResult{Columns: []string{"name", "as_select", "comment", "create_table_query"}}, nil
		}
		return clickHouseViewReaderQuery(query, args)
	}
}
