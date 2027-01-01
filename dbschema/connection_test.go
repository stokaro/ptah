package dbschema_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/connectgate"
)

func TestDatabaseConnectionWithSession_DiscardsSessionState(t *testing.T) {
	c := qt.New(t)
	conn, err := dbschema.ConnectToDatabase(
		t.Context(),
		"sqlite://"+filepath.Join(t.TempDir(), "session.db"),
	)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)

	err = conn.WithSession(t.Context(), func(scoped *dbschema.DatabaseConnection) error {
		_, execErr := scoped.ExecContext(
			t.Context(),
			"CREATE TEMP TABLE replay_session_state (id INTEGER PRIMARY KEY)",
		)
		return execErr
	})
	c.Assert(err, qt.IsNil)

	var count int
	err = conn.QueryRowContext(
		t.Context(),
		"SELECT COUNT(*) FROM temp.sqlite_schema WHERE name = ?",
		"replay_session_state",
	).Scan(&count)
	c.Assert(err, qt.IsNil)
	c.Assert(count, qt.Equals, 0)
}

func TestDatabaseConnectionWithSession_PreservesInMemorySQLiteLifetime(t *testing.T) {
	c := qt.New(t)
	conn, err := dbschema.ConnectToDatabase(t.Context(), "sqlite:///:memory:")
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)

	_, err = conn.ExecContext(t.Context(), "CREATE TABLE session_rows (id INTEGER PRIMARY KEY)")
	c.Assert(err, qt.IsNil)
	err = conn.WithSession(t.Context(), func(scoped *dbschema.DatabaseConnection) error {
		_, execErr := scoped.ExecContext(t.Context(), "INSERT INTO session_rows (id) VALUES (1)")
		return execErr
	})
	c.Assert(err, qt.IsNil)

	var count int
	err = conn.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM session_rows").Scan(&count)
	c.Assert(err, qt.IsNil)
	c.Assert(count, qt.Equals, 1)
}

func TestDatabaseConnectionWithIsolatedQuerySession_RollsBackWrites(t *testing.T) {
	c := qt.New(t)
	conn, err := dbschema.ConnectToDatabase(
		t.Context(),
		"sqlite://"+filepath.Join(t.TempDir(), "rollback.db"),
	)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)

	_, err = conn.Exec("CREATE TABLE users (id INTEGER PRIMARY KEY)")
	c.Assert(err, qt.IsNil)
	_, err = conn.Exec("INSERT INTO users (id) VALUES (1)")
	c.Assert(err, qt.IsNil)

	err = conn.WithIsolatedQuerySession(t.Context(), new(sql.TxOptions), func(queryer dbschema.IsolatedQueryer) error {
		attachmentRows, queryErr := queryer.QueryContext(t.Context(), "ATTACH DATABASE ':memory:' AS aux")
		c.Assert(queryErr, qt.IsNil)
		// ATTACH returns no rows, and the set still has to be advanced before
		// its terminal error means anything: database/sql writes the field
		// Rows.Err reads from Rows.Next alone.
		c.Assert(attachmentRows.Next(), qt.IsFalse)
		c.Assert(attachmentRows.Err(), qt.IsNil)
		c.Assert(attachmentRows.Close(), qt.IsNil)

		rows, queryErr := queryer.QueryContext(t.Context(), "DELETE FROM users RETURNING id")
		c.Assert(queryErr, qt.IsNil)
		defer rows.Close()
		c.Assert(rows.Next(), qt.IsTrue)
		var id int
		c.Assert(rows.Scan(&id), qt.IsNil)
		c.Assert(id, qt.Equals, 1)
		c.Assert(rows.Next(), qt.IsFalse)
		c.Assert(rows.Err(), qt.IsNil)
		return nil
	})
	c.Assert(err, qt.IsNil)

	var count int
	c.Assert(conn.QueryRow("SELECT count(*) FROM users").Scan(&count), qt.IsNil)
	c.Assert(count, qt.Equals, 1)
	c.Assert(
		conn.QueryRow("SELECT count(*) FROM pragma_database_list WHERE name = 'aux'").Scan(&count),
		qt.IsNil,
	)
	c.Assert(count, qt.Equals, 0)
}

func TestDatabaseConnectionWithIsolatedQuerySession_FailurePath(t *testing.T) {
	c := qt.New(t)

	t.Run("nil receiver", func(t *testing.T) {
		c := qt.New(t)
		var conn *dbschema.DatabaseConnection
		err := conn.WithIsolatedQuerySession(t.Context(), nil, func(dbschema.IsolatedQueryer) error {
			return nil
		})
		c.Assert(err, qt.ErrorMatches, "isolated query session requires an open database connection")
	})

	conn, err := dbschema.ConnectToDatabase(
		t.Context(),
		"sqlite://"+filepath.Join(t.TempDir(), "isolated-failures.db"),
	)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)

	t.Run("nil callback", func(t *testing.T) {
		c := qt.New(t)
		err := conn.WithIsolatedQuerySession(t.Context(), nil, nil)
		c.Assert(err, qt.ErrorMatches, "isolated query session callback is nil")
	})

	t.Run("callback error", func(t *testing.T) {
		c := qt.New(t)
		callbackErr := errors.New("callback failed")
		err := conn.WithIsolatedQuerySession(t.Context(), nil, func(dbschema.IsolatedQueryer) error {
			return callbackErr
		})
		c.Assert(err, qt.ErrorIs, callbackErr)
	})
}

func TestConnectToDatabase_InvalidURL(t *testing.T) {
	tests := []struct {
		name   string
		dbURL  string
		errMsg string
	}{
		{
			name:   "Invalid URL format",
			dbURL:  "not-a-url",
			errMsg: "invalid database URL: missing scheme",
		},
		{
			name:   "Empty URL",
			dbURL:  "",
			errMsg: "invalid database URL: missing scheme",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			conn, err := dbschema.ConnectToDatabase(context.Background(), tt.dbURL)
			c.Assert(err, qt.ErrorMatches, ".*"+tt.errMsg+".*")
			c.Assert(conn, qt.IsNil)
		})
	}
}

// TestConnect_AnUnknownScheme_FailurePath tells a caller that Ptah does not
// know the kind of database, apart from every error a known one gives. The
// error says it through the sentinel, so the caller need not read the text.
func TestConnect_AnUnknownScheme_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name    string
		connect func(context.Context, string) (*dbschema.DatabaseConnection, error)
	}{
		{name: "a database", connect: dbschema.ConnectToDatabase},
		{name: "a server", connect: dbschema.ConnectToServer},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			conn, err := test.connect(t.Context(), "NoSuchDB://app:secret@127.0.0.1:1/shop")

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedDialect)
			c.Assert(err, qt.ErrorMatches, `unsupported database dialect: nosuchdb`)
			c.Assert(conn, qt.IsNil)
		})
	}
}

// A URL the connection cannot read is refused before anything is dialed, and
// the refusal says what is wrong and repeats nothing of the password: net/url's
// own error quotes the whole URL, and for a password holding a "#" its reason
// quotes the start of the password as a port. These URLs name ports nothing
// listens on.
func TestConnectToDatabase_FailurePath_AnUnreadableURLKeepsItsPassword(t *testing.T) {
	tests := []struct {
		name    string
		dbURL   string
		wantErr string
	}{
		{
			name:    "a driver DSN with no scheme and a user net/url refuses as a scheme",
			dbURL:   "my_app:Pa55wordX9@tcp(127.0.0.1:1)/shop",
			wantErr: `invalid database URL: parse "my_app:\*\*\*@tcp\(127\.0\.0\.1:1\)/shop": first path segment in URL cannot contain colon`,
		},
		{
			// net/url reads the user as the scheme, and the user is not a
			// secret.
			name:    "a driver DSN with no scheme",
			dbURL:   "app:Pa55wordX9@tcp(127.0.0.1:1)/shop",
			wantErr: `unsupported database dialect: app`,
		},
		{
			name:    "a PostgreSQL password with a # in it",
			dbURL:   "postgres://app:Pa5#5wordX9@127.0.0.1:1/shop",
			wantErr: `invalid database URL: parse "postgres://app:\*\*\*@127\.0\.0\.1:1/shop": the user name or password cannot be read as written; .*`,
		},
		{
			name:    "a MySQL password with a # in it",
			dbURL:   "mysql://app:Pa5#5wordX9@127.0.0.1:1/shop",
			wantErr: `invalid database URL: invalid mysql URL: the user name or password cannot be read as written; .*`,
		},
		{
			name:    "a YDB password with a # in it",
			dbURL:   "ydb://app:Pa5#5wordX9@127.0.0.1:1/local",
			wantErr: `invalid database URL: parse "ydb://app:\*\*\*@127\.0\.0\.1:1/local": the user name or password cannot be read as written; .*`,
		},
		{
			// net/url reads host app, port 12345 and a database that is the
			// rest of the password, which pgx names when it cannot connect.
			name:    "a part of a password read as a database",
			dbURL:   "postgres://app:12345/5wordX9@127.0.0.1:1/shop?connect_timeout=1&host=127.0.0.1&port=1",
			wantErr: `(?s)failed to ping database: .*database=\*\*\*@127\.0\.0\.1:1/shop.*`,
		},
		{
			// pgx quotes this value when it cannot open the file it names.
			name:    "a secret parameter a driver repeats",
			dbURL:   "postgres://127.0.0.1:1/shop?sslkey=Pa5/5wordX9&sslcert=/nonexistent",
			wantErr: `(?s)failed to ping database: .*unable to read sslkey.*`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn, err := dbschema.ConnectToDatabase(c.Context(), test.dbURL)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(err, qt.Not(qt.ErrorMatches), `(?s).*(Pa5|wordX9).*`)
			c.Assert(conn, qt.IsNil)
		})
	}
}

// TestPostgreSQLConnection tests PostgreSQL connection (will fail if no server running)
// A refusal the caller's context carries is asked about every connection
// before anything is dialed, whichever connector opens it: these URLs name
// ports nothing listens on, so a connector that skipped the question would
// answer with a dial error instead.
func TestConnect_FailurePath_RefusedByTheContext(t *testing.T) {
	refuse := refuseDialects("postgres", "ydbs")
	tests := []struct {
		name    string
		connect func(context.Context, string) (*dbschema.DatabaseConnection, error)
		dbURL   string
	}{
		{name: "a database", connect: dbschema.ConnectToDatabase, dbURL: "postgres://127.0.0.1:1/app?connect_timeout=1"},
		{name: "a server", connect: dbschema.ConnectToServer, dbURL: "postgresql://127.0.0.1:1/app?connect_timeout=1"},
		// No built-in engine connects to ydbs, so the gate is asked about the
		// scheme as the URL spells it, before the generic refusal of an
		// unknown dialect.
		{name: "a scheme no built-in engine connects to", connect: dbschema.ConnectToDatabase, dbURL: "YDBS://127.0.0.1:1/local"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			conn, err := test.connect(connectgate.With(t.Context(), refuse), test.dbURL)

			c.Assert(err, qt.ErrorIs, errDialectRefused)
			c.Assert(conn, qt.IsNil)
		})
	}
}

// errDialectRefused is the error refuseDialects answers with.
var errDialectRefused = errors.New("the surface does not reach this dialect")

// refuseDialects refuses a connection to any of the dialects it names.
func refuseDialects(dialects ...string) connectgate.Refusal {
	return func(dialect string) error {
		if slices.Contains(dialects, dialect) {
			return errDialectRefused
		}
		return nil
	}
}

func TestPostgreSQLConnection_NoServer(t *testing.T) {
	c := qt.New(t)

	// This test expects to fail since we don't have a PostgreSQL server running
	// It's mainly to test that the connection logic works correctly
	conn, err := dbschema.ConnectToDatabase(context.Background(), "postgres://user:pass@localhost:5432/testdb")

	// We expect an error because no PostgreSQL server is running
	c.Assert(err, qt.IsNotNil)
	c.Assert(conn, qt.IsNil)

	// The error should be about connection failure, not about invalid URL or unsupported dialect
	c.Assert(err.Error(), qt.Not(qt.Contains), "unsupported database dialect")
	c.Assert(err.Error(), qt.Not(qt.Contains), "invalid database URL")
}

func TestSQLServerConnection_NoServer(t *testing.T) {
	c := qt.New(t)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	conn, err := dbschema.ConnectToDatabase(ctx, "sqlserver://sa:pass@localhost:1433?database=ptah&encrypt=disable")

	c.Assert(err, qt.IsNotNil)
	c.Assert(conn, qt.IsNil)
	c.Assert(err.Error(), qt.Not(qt.Contains), "unsupported database dialect")
	c.Assert(err.Error(), qt.Not(qt.Contains), "invalid database URL")
}

func TestConnectToDatabase_SQLiteMemory(t *testing.T) {
	c := qt.New(t)

	conn, err := dbschema.ConnectToDatabase(context.Background(), "sqlite:///:memory:")
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)

	info := conn.Info()
	c.Assert(info.Dialect, qt.Equals, "sqlite")
	c.Assert(info.Schema, qt.Equals, "main")
	c.Assert(info.Version, qt.Not(qt.Equals), "")

	var foreignKeys int
	err = conn.QueryRowContext(context.Background(), "PRAGMA foreign_keys").Scan(&foreignKeys)
	c.Assert(err, qt.IsNil)
	c.Assert(foreignKeys, qt.Equals, 1)
}

func TestConnectToDatabase_SQLiteFile(t *testing.T) {
	c := qt.New(t)

	dbPath := filepath.Join(t.TempDir(), "ptah.sqlite")
	conn, err := dbschema.ConnectToDatabase(context.Background(), "sqlite://"+dbPath)
	c.Assert(err, qt.IsNil)
	_, err = conn.ExecContext(context.Background(), "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL)")
	c.Assert(err, qt.IsNil)
	c.Assert(conn.Close(), qt.IsNil)

	reopened, err := dbschema.ConnectToDatabase(context.Background(), "sqlite://"+dbPath)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(reopened)

	schema, err := reopened.Reader().ReadSchemaContext(t.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(schema.Tables, qt.HasLen, 1)
	c.Assert(schema.Tables[0].Name, qt.Equals, "users")
}

// TestConnectToDatabase_SQLiteURLFromPathEscapesFilename opens a database whose
// name carries every character the URL form would otherwise read as syntax, and
// finds the file where it asked for it.
//
// The name omits "?", which Win32 reserves along with < > : " / \ | * -- a file
// carrying one cannot be created on Windows at all, so a round trip through the
// filesystem cannot carry that half of the guarantee everywhere.
// TestSQLiteURLFromPath_EscapesEveryCharacterThatWouldReadAsSyntax keeps it, as
// a string, on every platform.
func TestConnectToDatabase_SQLiteURLFromPathEscapesFilename(t *testing.T) {
	c := qt.New(t)

	dbPath := filepath.Join(t.TempDir(), "space % fragment#.sqlite")
	conn, err := dbschema.ConnectToDatabase(
		context.Background(),
		atlasurl.SQLiteURLFromPath(dbPath),
	)
	c.Assert(err, qt.IsNil)
	c.Assert(conn.Close(), qt.IsNil)

	info, err := os.Stat(dbPath)
	c.Assert(err, qt.IsNil)
	c.Assert(info.Mode().IsRegular(), qt.IsTrue)
}

// TestSQLiteURLFromPath_EscapesEveryCharacterThatWouldReadAsSyntax keeps the
// half the filesystem round trip above had to give up.
//
// A "?" starts SQLite's own query string and a "#" its fragment, so an
// unescaped one in a filename silently truncates the path the driver opens.
// This asserts the escaping directly, which is the only way to make the claim
// on a platform that cannot hold such a file.
func TestSQLiteURLFromPath_EscapesEveryCharacterThatWouldReadAsSyntax(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{name: "a question mark cannot start a query", in: "/db/a?b.sqlite", want: "sqlite:file:/db/a%3Fb.sqlite"},
		{name: "a hash cannot start a fragment", in: "/db/a#b.sqlite", want: "sqlite:file:/db/a%23b.sqlite"},
		{name: "a percent cannot start an escape", in: "/db/a%b.sqlite", want: "sqlite:file:/db/a%25b.sqlite"},
		{name: "a space stays one path element", in: "/db/a b.sqlite", want: "sqlite:file:/db/a%20b.sqlite"},
		{name: "an ordinary name is untouched", in: "/db/plain.sqlite", want: "sqlite:file:/db/plain.sqlite"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(atlasurl.SQLiteURLFromPath(test.in), qt.Equals, test.want)
		})
	}
}

// stuckPostgresURL spins up a local TCP listener that completes the TCP
// handshake but never reads from the socket, so the PostgreSQL protocol
// handshake stalls indefinitely. This is the most portable way to simulate
// "host accepts but never answers" without depending on routing tables or
// reserved IP blocks (those behave differently on offline/restricted hosts).
//
// The listener and a sentinel "drainer" goroutine are wired to a cancelable
// context so the test can guarantee the goroutine exits even if the call
// under test races ahead.
func stuckPostgresURL(t *testing.T) string {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	stop := make(chan struct{})
	go func() {
		// Accept and hold connections until the test ends. Holding the conn
		// stops the kernel from sending an RST, so the Postgres handshake
		// hangs waiting for server bytes instead of failing fast.
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				<-stop
				_ = c.Close()
			}(conn)
		}
	}()

	t.Cleanup(func() {
		close(stop)
		_ = ln.Close()
	})

	return fmt.Sprintf("postgres://user:pass@%s/db", ln.Addr())
}

// TestConnectToDatabase_CanceledContext is the acceptance test for issue #139.
// A pre-canceled context must short-circuit the call so that
// ConnectToDatabase returns promptly with context.Canceled.
func TestConnectToDatabase_CanceledContext(t *testing.T) {
	c := qt.New(t)

	dbURL := stuckPostgresURL(t)

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel before the call to guarantee the ping never starts.

	start := time.Now()
	conn, err := dbschema.ConnectToDatabase(ctx, dbURL)
	elapsed := time.Since(start)

	c.Assert(conn, qt.IsNil)
	c.Assert(err, qt.IsNotNil)
	c.Assert(err, qt.ErrorIs, context.Canceled,
		qt.Commentf("expected context.Canceled in error chain, got: %v", err))

	// "Promptly" is intentionally loose to avoid flakiness on slow CI runners,
	// but well below the multi-second TCP timeout the bug describes.
	c.Assert(elapsed < 2*time.Second, qt.IsTrue,
		qt.Commentf("ConnectToDatabase took %s with a canceled context, want <2s", elapsed))
}

// TestConnectToDatabase_DeadlineExceeded covers the typical --connect-timeout
// case: a context that expires while the connection attempt is pending must
// surface context.DeadlineExceeded instead of hanging.
func TestConnectToDatabase_DeadlineExceeded(t *testing.T) {
	c := qt.New(t)

	dbURL := stuckPostgresURL(t)

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	start := time.Now()
	conn, err := dbschema.ConnectToDatabase(ctx, dbURL)
	elapsed := time.Since(start)

	c.Assert(conn, qt.IsNil)
	c.Assert(err, qt.IsNotNil)
	c.Assert(err, qt.ErrorIs, context.DeadlineExceeded,
		qt.Commentf("expected context.DeadlineExceeded in error chain, got: %v", err))

	// Generous upper bound — the deadline is 200ms; allow for handshake +
	// scheduling slack without flaking on slow CI runners.
	c.Assert(elapsed < 5*time.Second, qt.IsTrue,
		qt.Commentf("ConnectToDatabase took %s with a 200ms deadline, want <5s", elapsed))
}

// TestDatabaseConnection_SeedsIsNilWhereSeedsRunAsStatements pins that an
// engine whose seed files run as split statements hands the seeder no seed
// service, so the seeder takes its own path there. YDB's service is driven by
// the live seed tests, which a missing one would refuse.
func TestDatabaseConnection_SeedsIsNilWhereSeedsRunAsStatements(t *testing.T) {
	c := qt.New(t)
	conn, err := dbschema.ConnectToDatabase(c.Context(), "sqlite://:memory:")
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(conn.Close(), qt.IsNil) })

	c.Assert(conn.Seeds(), qt.IsNil)
}

func TestDatabaseConnectionWithIsolatedQuerySession_SQLiteReadOnly(t *testing.T) {
	c := qt.New(t)
	ctx := t.Context()
	conn, err := dbschema.ConnectToDatabase(ctx, "sqlite://:memory:")
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	_, err = conn.ExecContext(ctx, "CREATE TABLE test_readonly(id int)")
	c.Assert(err, qt.IsNil)
	err = conn.WithIsolatedQuerySession(ctx, &sql.TxOptions{ReadOnly: true}, func(q dbschema.IsolatedQueryer) error {
		return insertOnReadOnlySession(ctx, q)
	})
	c.Assert(err, qt.ErrorMatches, "(?s).*readonly.*")
	_, err = conn.ExecContext(ctx, "INSERT INTO test_readonly VALUES (8)")
	c.Assert(err, qt.IsNil)
}

func insertOnReadOnlySession(ctx context.Context, q dbschema.IsolatedQueryer) error {
	rows, err := q.QueryContext(ctx, "INSERT INTO test_readonly VALUES (7) RETURNING id")
	if err != nil {
		return err
	}
	defer rows.Close()
	if rows.Next() {
		var id int
		return rows.Scan(&id)
	}
	return rows.Err()
}
