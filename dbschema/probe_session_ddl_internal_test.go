package dbschema

// White-box testing required: what is under test is a statement
// WithRolledBackTransaction issues INSIDE the transaction it owns, observed by
// wiring a recording fake driver into a DatabaseConnection's unexported db
// field. Nothing in the public surface can observe the order of statements on
// one connection, and reaching it from outside would mean a live CockroachDB.

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/internal/dbschema/dbtest"
)

// TestWithRolledBackTransaction_AsksOnlyTheServerThatWouldCommitTheDDL pins who is asked to
// keep DDL inside the transaction, and who is not.
//
// CockroachDB defaults autocommit_before_ddl to on, so the DDL a probe creates
// makes the server commit the transaction the probe is holding. Measured on
// cockroachdb/cockroach:v25.4.0, `ptah schema apply --dry-run` against any
// schema with a CHECK constraint then failed on the recovery rather than on the
// probe:
//
//	ERROR: savepoint "ptah_check_probe" does not exist (SQLSTATE 3B001)
//
// The PostgreSQL row is not decoration. That server has no such variable and
// answers `unrecognized configuration parameter`, and a failed statement inside
// a PostgreSQL transaction poisons every later one -- so asking everybody would
// break the servers that were working (stokaro/ptah#2140).
func TestWithRolledBackTransaction_AsksOnlyTheServerThatWouldCommitTheDDL(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		version string
		wants   bool
	}{
		{
			name:    "a server that would commit the DDL",
			dialect: platform.CockroachDB,
			version: "CockroachDB CCL v25.4.0 (x86_64-pc-linux-gnu, built 2025/10/28)",
			wants:   true,
		},
		{
			// The control, and the one a too-wide rule breaks.
			name:    "PostgreSQL, which has no such variable",
			dialect: platform.Postgres,
			version: "PostgreSQL 17.6 on x86_64-pc-linux-gnu, compiled by gcc",
			wants:   false,
		},
		{
			// A server nobody recognized is left alone for the same reason as
			// PostgreSQL: an unknown variable is an error, and an error inside
			// the transaction is worse than the setting being wrong.
			name:    "a version this does not recognize",
			dialect: platform.Postgres,
			version: "",
			wants:   false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var executed []string
			db := dbtest.OpenWithExec(
				t,
				func(string, []driver.NamedValue) (dbtest.QueryResult, error) {
					return dbtest.QueryResult{Columns: []string{"value"}, Rows: [][]driver.Value{{int64(1)}}}, nil
				},
				func(statement string, _ []driver.NamedValue) (driver.Result, error) {
					executed = append(executed, statement)
					return driver.RowsAffected(0), nil
				},
			)
			conn := &DatabaseConnection{db: db.SQL, info: catalog.ServerInfo{Dialect: test.dialect, Version: test.version}}

			ran, err := conn.WithRolledBackTransaction(context.Background(), "probe", func(ctx context.Context, tx *sql.Tx) error {
				_, execErr := tx.ExecContext(ctx, "CREATE TEMPORARY TABLE probe (id int)")
				return execErr
			})

			c.Assert(err, qt.IsNil)
			c.Assert(ran, qt.IsTrue)
			// The body's own statement is always there, so a run that executed
			// nothing cannot pass for one that asked correctly.
			c.Assert(executed, qt.Contains, "CREATE TEMPORARY TABLE probe (id int)")
			c.Assert(askedToKeepDDL(executed), qt.Equals, test.wants)
		})
	}
}

// TestWithRolledBackTransaction_AsksBeforeTheBodyRuns pins the order, which is the whole
// point: the setting has to be in force before the first DDL, because it is the
// first DDL that triggers the commit it prevents.
func TestWithRolledBackTransaction_AsksBeforeTheBodyRuns(t *testing.T) {
	c := qt.New(t)
	var executed []string
	db := dbtest.OpenWithExec(
		t,
		func(string, []driver.NamedValue) (dbtest.QueryResult, error) {
			return dbtest.QueryResult{Columns: []string{"value"}, Rows: [][]driver.Value{{int64(1)}}}, nil
		},
		func(statement string, _ []driver.NamedValue) (driver.Result, error) {
			executed = append(executed, statement)
			return driver.RowsAffected(0), nil
		},
	)
	conn := &DatabaseConnection{
		db:   db.SQL,
		info: catalog.ServerInfo{Dialect: platform.CockroachDB, Version: "CockroachDB CCL v25.4.0"},
	}

	_, err := conn.WithRolledBackTransaction(context.Background(), "probe", func(ctx context.Context, tx *sql.Tx) error {
		_, execErr := tx.ExecContext(ctx, "CREATE TEMPORARY TABLE probe (id int)")
		return execErr
	})

	c.Assert(err, qt.IsNil)
	c.Assert(indexOfKeepDDL(executed) < indexOf(executed, "CREATE TEMPORARY TABLE probe (id int)"), qt.IsTrue,
		qt.Commentf("statements: %v", executed))
}

// TestWithRolledBackTransaction_DropsWhatTheProbeLeftOnYugabyteDB pins where the
// take-back runs on a server whose rollback leaves DDL in place. The session
// gets its temporary schema before the savepoint the transaction is watched
// with, so a rollback to that savepoint, or to a probe's own, cannot make the
// session forget the schema; and what the body created is dropped after the
// body, inside the transaction. Measured on YugabyteDB 2026.1.2, a probe table
// left behind keeps `DROP TYPE` of a type its column has failing with 2BP01
// after the session ends (stokaro/ptah#6735).
func TestWithRolledBackTransaction_DropsWhatTheProbeLeftOnYugabyteDB(t *testing.T) {
	c := qt.New(t)
	var executed []string
	db := dbtest.OpenWithExec(
		t,
		yugabyteSessionWithoutTemporarySchema,
		func(statement string, _ []driver.NamedValue) (driver.Result, error) {
			executed = append(executed, statement)
			return driver.RowsAffected(0), nil
		},
	)
	conn := &DatabaseConnection{
		db:   db.SQL,
		info: catalog.ServerInfo{Dialect: platform.YugabyteDB, Version: "PostgreSQL 15.12-YB-2026.1.2.0-b0"},
	}

	ran, err := conn.WithRolledBackTransaction(context.Background(), "probe", func(ctx context.Context, tx *sql.Tx) error {
		_, execErr := tx.ExecContext(ctx, "CREATE TEMPORARY TABLE probe (id int)")
		return execErr
	})

	c.Assert(err, qt.IsNil)
	c.Assert(ran, qt.IsTrue)
	c.Assert(executed, qt.DeepEquals, []string{
		"SET LOCAL standard_conforming_strings = on",
		"SAVEPOINT ptah_probe_temporary_schema",
		"CREATE TEMPORARY TABLE ptah_probe_temporary_schema ()",
		"DROP TABLE pg_temp.ptah_probe_temporary_schema",
		"RELEASE SAVEPOINT ptah_probe_temporary_schema",
		"SAVEPOINT ptah_probe_transaction",
		"CREATE TEMPORARY TABLE probe (id int)",
		"DROP TABLE IF EXISTS pg_temp.probe CASCADE",
	})
}

// yugabyteSessionWithoutTemporarySchema answers a YugabyteDB session that has
// no temporary schema yet, and whose temporary schema holds one probe table
// whenever it is listed.
func yugabyteSessionWithoutTemporarySchema(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
	if strings.HasPrefix(query, "SELECT pg_my_temp_schema()") {
		return dbtest.QueryResult{Columns: []string{"oid"}, Rows: [][]driver.Value{{int64(0)}}}, nil
	}
	if strings.Contains(query, "pg_identify_object") {
		return dbtest.QueryResult{Columns: []string{"catalog", "oid", "format"}, Rows: [][]driver.Value{
			{"pg_class", int64(16500), "DROP TABLE IF EXISTS pg_temp.probe CASCADE"},
		}}, nil
	}
	return dbtest.QueryResult{Columns: []string{"value"}, Rows: [][]driver.Value{{int64(1)}}}, nil
}

// askedToKeepDDL reports whether the session was told to keep DDL where it was
// put, so a row states one fact rather than picking an assertion.
func askedToKeepDDL(executed []string) bool {
	return indexOfKeepDDL(executed) >= 0
}

func indexOfKeepDDL(executed []string) int {
	for i, statement := range executed {
		if strings.Contains(statement, "autocommit_before_ddl") {
			return i
		}
	}
	return -1
}

func indexOf(executed []string, want string) int {
	for i, statement := range executed {
		if statement == want {
			return i
		}
	}
	return -1
}
