package pgconnect_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/internal/connector/pgconnect"
	"ptah.run/internal/dbschema/dbtest"
)

// yugabyteBanner is the version() of the YugabyteDB release the take-back was
// measured on.
const yugabyteBanner = "PostgreSQL 15.12-YB-2026.1.2.0-b0 on aarch64-unknown-linux-gnu, compiled by clang version 21.1.1"

// The statements that make a session's temporary schema.
var makeTemporarySchema = []string{
	"SAVEPOINT ptah_probe_temporary_schema",
	"CREATE TEMPORARY TABLE ptah_probe_temporary_schema ()",
	"DROP TABLE pg_temp.ptah_probe_temporary_schema",
	"RELEASE SAVEPOINT ptah_probe_temporary_schema",
}

// temporarySchemaServer is a scripted session. pg_my_temp_schema() answers
// schema; each listing of the temporary schema answers the next entry of
// listings, as catalog, OID and drop statement; an executed statement is
// recorded and answered with its entry in refusals.
type temporarySchemaServer struct {
	schema    int64
	listings  [][][]driver.Value
	refusals  map[string]error
	executed  []string
	listedFor int
}

func (s *temporarySchemaServer) query(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
	if strings.HasPrefix(query, "SELECT pg_my_temp_schema()") {
		return dbtest.QueryResult{Columns: []string{"pg_my_temp_schema"}, Rows: [][]driver.Value{{s.schema}}}, nil
	}
	rows := s.listings[s.listedFor]
	s.listedFor++
	return dbtest.QueryResult{Columns: []string{"catalog", "oid", "format"}, Rows: rows}, nil
}

func (s *temporarySchemaServer) exec(query string, _ []driver.NamedValue) (driver.Result, error) {
	s.executed = append(s.executed, query)
	return driver.RowsAffected(0), s.refusals[query]
}

// begin opens a transaction on the scripted session.
//
// The transaction's context outlives the test's. database/sql rolls back a
// transaction when its context is canceled, and the test's context is
// canceled just before the cleanup runs, so on the test's context the
// cleanup's Rollback races that rollback: on windows-latest it lost and
// returned sql.ErrTxDone.
func (s *temporarySchemaServer) begin(c *qt.C) (*dbtest.DB, *sql.Tx) {
	c.Helper()
	db := dbtest.OpenWithExec(c, s.query, s.exec)
	tx, err := db.SQL.BeginTx(context.WithoutCancel(c.Context()), nil)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(tx.Rollback(), qt.IsNil) })
	return db, tx
}

// ownerTable and probeTable are rows of a temporary-schema listing: a table
// the session held before the probe, and one the probe made.
var (
	ownerTable = []driver.Value{"pg_class", int64(16400), "DROP TABLE IF EXISTS pg_temp.owner_scratch CASCADE"}
	probeTable = []driver.Value{"pg_class", int64(16500), "DROP TABLE IF EXISTS pg_temp.ptah_column_probe_1 CASCADE"}
	probeType  = []driver.Value{"pg_type", int64(16510), "DROP TYPE IF EXISTS pg_temp.ptah_domain_probe_0 CASCADE"}
)

// On YugabyteDB the take-back drops what the probe added to the session's
// temporary schema, and nothing the session held before. A session with no
// temporary schema gets one before the probe runs, so that a rollback to a
// probe's savepoint cannot make the session forget it.
func TestTakeBackProbeDDL_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		schema   int64
		listings [][][]driver.Value
		want     []string
	}{
		{
			name:     "a session holding temporary objects",
			schema:   16390,
			listings: [][][]driver.Value{{ownerTable}, {ownerTable, probeTable, probeType}},
			want: []string{
				"DROP TABLE IF EXISTS pg_temp.ptah_column_probe_1 CASCADE",
				"DROP TYPE IF EXISTS pg_temp.ptah_domain_probe_0 CASCADE",
			},
		},
		{
			name:     "a session with no temporary schema",
			listings: [][][]driver.Value{{probeTable}},
			want:     append(append([]string(nil), makeTemporarySchema...), "DROP TABLE IF EXISTS pg_temp.ptah_column_probe_1 CASCADE"),
		},
		{
			name:     "a probe that made nothing",
			schema:   16390,
			listings: [][][]driver.Value{{ownerTable}, {ownerTable}},
			want:     nil,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			server := &temporarySchemaServer{schema: test.schema, listings: test.listings}
			_, tx := server.begin(c)

			takeBack, err := pgconnect.Service{}.TakeBackProbeDDL(c.Context(), tx, catalog.ServerInfo{Version: yugabyteBanner})

			c.Assert(err, qt.IsNil)
			c.Assert(takeBack(c.Context()), qt.IsNil)
			c.Assert(server.executed, qt.DeepEquals, test.want)
		})
	}
}

// PostgreSQL and CockroachDB roll a probe's DDL back, so nothing is asked of
// the server and there is nothing to take back.
func TestTakeBackProbeDDL_RollbackUndoesDDL(t *testing.T) {
	for _, banner := range []string{
		"PostgreSQL 18.1 (Debian 18.1-1.pgdg13+2) on aarch64-unknown-linux-gnu",
		"CockroachDB CCL v26.4.1 (aarch64-unknown-linux-gnu, built 2026/11/03 12:00:00, go1.25.5)",
	} {
		t.Run(banner, func(t *testing.T) {
			c := qt.New(t)
			server := &temporarySchemaServer{}
			db, tx := server.begin(c)

			takeBack, err := pgconnect.Service{}.TakeBackProbeDDL(c.Context(), tx, catalog.ServerInfo{Version: banner})

			c.Assert(err, qt.IsNil)
			c.Assert(takeBack, qt.IsNil)
			c.Assert(db.QueryCount(), qt.Equals, 0)
			c.Assert(server.executed, qt.IsNil)
		})
	}
}

// A session that may not make a temporary table cannot make a probe's either:
// the refusal is rolled back to its savepoint, the transaction goes on, and
// there is nothing to take back.
func TestTakeBackProbeDDL_RefusedTemporaryTable(t *testing.T) {
	c := qt.New(t)
	refused := errors.New("ERROR: cannot execute CREATE TABLE in a read-only transaction (SQLSTATE 25006)")
	server := &temporarySchemaServer{refusals: map[string]error{makeTemporarySchema[1]: refused}}
	_, tx := server.begin(c)

	takeBack, err := pgconnect.Service{}.TakeBackProbeDDL(c.Context(), tx, catalog.ServerInfo{Version: yugabyteBanner})

	c.Assert(err, qt.IsNil)
	c.Assert(takeBack, qt.IsNil)
	c.Assert(server.executed, qt.DeepEquals, []string{
		"SAVEPOINT ptah_probe_temporary_schema",
		"CREATE TEMPORARY TABLE ptah_probe_temporary_schema ()",
		"ROLLBACK TO SAVEPOINT ptah_probe_temporary_schema",
	})
}

// A drop the server refuses is the take-back's error, so the probe's caller
// learns that an object outlives the probe.
func TestTakeBackProbeDDL_FailurePath(t *testing.T) {
	c := qt.New(t)
	refused := errors.New("ERROR: cannot drop table ptah_column_probe_1 (SQLSTATE 2BP01)")
	server := &temporarySchemaServer{
		schema:   16390,
		listings: [][][]driver.Value{nil, {probeTable}},
		refusals: map[string]error{"DROP TABLE IF EXISTS pg_temp.ptah_column_probe_1 CASCADE": refused},
	}
	_, tx := server.begin(c)
	takeBack, err := pgconnect.Service{}.TakeBackProbeDDL(c.Context(), tx, catalog.ServerInfo{Version: yugabyteBanner})
	c.Assert(err, qt.IsNil)

	err = takeBack(c.Context())

	c.Assert(err, qt.ErrorIs, refused)
	c.Assert(err, qt.ErrorMatches, `drop a temporary object a probe made: .*SQLSTATE 2BP01.*`)
}
