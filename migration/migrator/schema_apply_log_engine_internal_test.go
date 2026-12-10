package migrator

// White-box testing required: the engine clause is chosen from the engine of
// the database the log is created in, which only a ClickHouse connection
// reports, and a unit test opens none. The exported path is driven against
// a server by
// integration/clickhouse_replicated_apply_log_e2e_test.go.

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
)

// TestDatabaseEngineClause_HappyPath reads the clause each built-in descriptor
// states for a database engine. A Replicated ClickHouse database takes the
// bare replicated engine, every other ClickHouse database the usual MergeTree,
// and a dialect that states no database engine clause keeps its usual clause
// whatever the database reports.
func TestDatabaseEngineClause_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		dialect  string
		database string
		want     string
	}{
		{name: "replicated clickhouse database", dialect: platform.ClickHouse, database: "Replicated", want: " ENGINE = ReplicatedMergeTree"},
		{name: "atomic clickhouse database", dialect: platform.ClickHouse, database: "Atomic", want: " ENGINE = MergeTree"},
		{name: "ordinary clickhouse database", dialect: platform.ClickHouse, database: "Ordinary", want: " ENGINE = MergeTree"},
		{name: "engine in another case", dialect: platform.ClickHouse, database: "replicated", want: " ENGINE = MergeTree"},
		{name: "mysql keeps its clause", dialect: platform.MySQL, database: "Replicated", want: " ENGINE=InnoDB"},
		{name: "postgres takes no clause", dialect: platform.Postgres, database: "Replicated", want: ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := databaseEngineClause(test.dialect, revisionTableFor(test.dialect), test.database)

			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestDatabaseEngineClause_OnlyClickHouseReadsTheDatabase pins which
// descriptors ask the server for the database engine: the migrator runs the
// query before it creates the log, and an engine that states none sends no
// extra statement.
func TestDatabaseEngineClause_OnlyClickHouseReadsTheDatabase(t *testing.T) {
	tests := []struct {
		dialect string
		want    bool
	}{
		{dialect: platform.ClickHouse, want: true},
		{dialect: platform.MySQL, want: false},
		{dialect: platform.Postgres, want: false},
		{dialect: platform.SQLite, want: false},
	}
	for _, test := range tests {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(revisionTableFor(test.dialect).DatabaseEngineQuery != "", qt.Equals, test.want)
		})
	}
}
