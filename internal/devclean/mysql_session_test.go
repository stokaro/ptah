package devclean_test

import (
	"context"
	"database/sql"
	"encoding/hex"
	"slices"
	"strings"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/dataext"
	"ptah.run/core/platform/capability"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/devclean"
)

// replaySession is a dev session that reads statements as the guard does. On
// a MySQL or MariaDB server it runs as 'replay'@'%', an account no statement
// below names, holding no role; on SQL Server it is in the database ptah_dev
// and reaches every database a statement names; on ClickHouse its database is
// an Atomic one, on a server with one Keeper connection whose default replica
// path names the table's UUID, and it prints a statement back as it is
// written. It answers each query a
// session guard asks, which it tells apart by a word only that query holds.
type replaySession struct{}

func (replaySession) QueryRowContext(_ context.Context, query string, args ...any) dataext.Row {
	if strings.Contains(query, "formatQuery") {
		return printedRow(args[0].(string))
	}
	marker := slices.IndexFunc(replaySessionMarkers, func(marker string) bool { return strings.Contains(query, marker) })
	return replaySessionAnswers[marker]
}

// replaySessionMarkers tell the session guards' queries apart: the setting
// only the PostgreSQL family reads, the SQL Server guard's read of its
// database, and its question whether a name is a database the session
// reaches, then the ClickHouse guard's read of its database's engine, of
// the server's default replica path, of its Keeper connections, of the
// settings the session changes, its probe of the cleanup's drop settings, of
// its settings and of its MergeTree settings, its read of the server's version,
// its check of the cleanup's grants, its probe of the setting the cleanup
// reads view storage with and its probes of the system tables the read after
// a run needs. A query holding none of them is the MySQL or MariaDB guard's.
var replaySessionMarkers = []string{
	"standard_conforming_strings", "DB_NAME()", "HAS_DBACCESS", "system.databases", "default_replica_path",
	"zookeeper_connection", "WHERE changed", "getSetting('readonly')", "system.settings", "system.merge_tree_settings",
	"version()", "CHECK GRANT", "show_table_uuid_in_table_create_query_if_not_nil", " WHERE 0",
}

// replaySessionAnswers are the rows of the session guards' queries, by the
// index of their marker: a MySQL or MariaDB guard reads the client character
// set, the account and its roles; a PostgreSQL-family guard reads
// client_encoding, standard_conforming_strings, the catalog's names, the
// search path, the rules and the database, and a catalog that names nothing
// leaves the guard to the rule it reads without a session; a SQL Server guard
// reads the database, and learns that the session reaches every database, so
// that every name of another database is refused; a ClickHouse guard learns
// that the session changes no setting, filters no table, runs the cleanup's
// drop settings and may write, and reads a few settings with their types,
// and the MergeTree settings, on a server of 26.11 where the session holds the
// grants the cleanup needs.
var replaySessionAnswers = map[int]dataext.Row{
	-1: replaySessionRow{"utf8mb4", "replay@%", "[]"},
	0: replaySessionRow{
		"UTF8", "on", "[]",
		`{"existing": ["public"], "setting": "\"$user\", public", "user": "ptah", "schemas": ["public"]}`,
		"[]", "ptah_dev",
	},
	1:  replaySessionRow{"ptah_dev"},
	2:  reachedDatabaseRow{},
	3:  replaySessionRow{"Atomic"},
	4:  replaySessionRow{"/clickhouse/tables/{uuid}/{shard}"},
	5:  countRow{},
	6:  replaySessionRow{hex.EncodeToString([]byte("{}")) + "\n"},
	7:  writableRow{},
	8:  replaySessionRow{"max_threads\tMaxThreads\nmutations_sync\tUInt64\nformat_schema_source\tString"},
	9:  replaySessionRow{"index_granularity\nstorage_policy"},
	10: replaySessionRow{"26.11.1.1"},
	11: countRow{},
	12: countRow{},
	13: countRow{},
}

type replaySessionRow []string

func (r replaySessionRow) Scan(dest ...any) error {
	for index, value := range r {
		*dest[index].(*string) = value
	}
	return nil
}

func (replaySessionRow) Err() error { return nil }

// printedRow is formatQuery printing a statement back as the guard reads it:
// with every comment taken out, which is all the ClickHouse statements these
// tests send need of it.
func printedRow(statement string) dataext.Row {
	return replaySessionRow{strings.TrimSpace(sqlutil.StripCommentsForSession(statement, "clickhouse", capability.Capabilities{}))}
}

// countRow is a count() answering 1: the table system.zookeeper_connection
// exists, and holds one connection.
type countRow struct{}

func (countRow) Scan(dest ...any) error {
	*dest[0].(*uint64) = 1
	return nil
}

func (countRow) Err() error { return nil }

// writableRow is the probe of the cleanup's drop settings answering
// readonly = 0: the server runs the clause, and the session may write.
type writableRow struct{}

func (writableRow) Scan(dest ...any) error {
	*dest[0].(*uint64) = 0
	return nil
}

func (writableRow) Err() error { return nil }

// reachedDatabaseRow is HAS_DBACCESS answering 1.
type reachedDatabaseRow struct{}

func (reachedDatabaseRow) Scan(dest ...any) error { return dest[0].(sql.Scanner).Scan(int64(1)) }

func (reachedDatabaseRow) Err() error { return nil }

// forSession is guard bound to replaySession, as the guard of a run is bound
// to the session it replays on; see session_binding_internal_test.go. A
// guard that read no session refuses every MySQL or MariaDB statement that
// spells out an account.
func forSession(c *qt.C, guard *devclean.ReplayGuard) *devclean.ReplayGuard {
	c.Helper()
	bound, err := guard.BindSessionForTest(c.Context(), replaySession{})
	c.Assert(err, qt.IsNil)
	return bound
}
