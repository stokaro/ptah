package clickhouse_test

import (
	"database/sql/driver"
	"errors"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/dbschema/clickhouse"
	"ptah.run/internal/dbschema/dbtest"
)

// errServerSettings is what the fake server answers a read of
// system.server_settings with when a test says the read must not happen or
// must fail.
var errServerSettings = errors.New("system.server_settings is not readable")

// replicaDefaultsQuery answers the table read with one table of engine, and
// the read of system.server_settings with settings, or with
// errServerSettings when settings is nil.
func replicaDefaultsQuery(engine string, settings [][]driver.Value) dbtest.QueryHandler {
	tables := settingsReaderQuery(engine)
	return func(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
		if !strings.Contains(query, "FROM system.server_settings") {
			return tables(query, args)
		}
		if settings == nil {
			return dbtest.QueryResult{}, errServerSettings
		}
		return dbtest.QueryResult{Columns: []string{"name", "value"}, Rows: settings}, nil
	}
}

// A table of a Replicated engine records the server's replica defaults, with
// {database} and {table} filled in for the table as the server fills them in
// when it creates one; a table of any other engine records none and does not
// read them.
func TestReadSchemaRecordsReplicaDefaults_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name, engine string
		settings     [][]driver.Value
		want         chschema.ReplicaDefaults
	}{
		{
			name:     "the server's own defaults",
			engine:   "ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}') ORDER BY id",
			settings: [][]driver.Value{{"default_replica_path", "/clickhouse/tables/{uuid}/{shard}"}, {"default_replica_name", "{replica}"}},
			want:     chschema.ReplicaDefaults{Path: "/clickhouse/tables/{uuid}/{shard}", Name: "{replica}"},
		},
		{
			name:     "defaults naming the database and the table",
			engine:   "ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/default/events', '{replica}', id) ORDER BY id",
			settings: [][]driver.Value{{"default_replica_path", "/clickhouse/tables/{shard}/{database}/{table}"}, {"default_replica_name", "{replica}-{table}"}},
			want:     chschema.ReplicaDefaults{Path: "/clickhouse/tables/{shard}/default/events", Name: "{replica}-events"},
		},
		{
			name:     "a server that lists neither",
			engine:   "ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}') ORDER BY id",
			settings: make([][]driver.Value, 0),
		},
		{name: "an engine that is not replicated", engine: "MergeTree ORDER BY id"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.OpenOneConnection(t, replicaDefaultsQuery(test.engine, test.settings))
			observed, err := clickhouse.NewClickHouseReader(db.SQL, "default").ReadSchemaContext(t.Context())
			c.Assert(err, qt.IsNil)
			c.Assert(observed.Tables, qt.HasLen, 1)
			value, found, err := schemaext.FacetAs[*chschema.ObservedTable](observed.Tables[0].Facets, chschema.TableKind)
			c.Assert(err, qt.IsNil)
			c.Assert(found, qt.IsTrue)
			c.Assert(value.ReplicaDefaults, qt.Equals, test.want)
		})
	}
}

// A read that cannot ask the server for its replica defaults fails rather than
// recording none, which would make a bare declaration plan a rebuild.
func TestReadSchemaRecordsReplicaDefaults_FailurePath(t *testing.T) {
	c := qt.New(t)
	db := dbtest.OpenOneConnection(t, replicaDefaultsQuery("ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}') ORDER BY id", nil))
	observed, err := clickhouse.NewClickHouseReader(db.SQL, "default").ReadSchemaContext(t.Context())
	c.Assert(err, qt.ErrorMatches, `.*table "events": read the server's default_replica_path and default_replica_name: .*system.server_settings is not readable.*`)
	c.Assert(observed, qt.IsNil)
}
