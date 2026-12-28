package dbschema_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasurl"
	sqliteurl "ptah.run/internal/dburlext/sqlite"
)

// TestDatabaseConnectionSingleSession_InMemory names the databases that live
// in their connection's one session. Each in-memory spelling is one, the
// shared cache included, since that database still ends with its last
// connection.
func TestDatabaseConnectionSingleSession_InMemory(t *testing.T) {
	tests := []struct {
		name string
		url  string
	}{
		{name: "the memory path", url: "sqlite://:memory:"},
		{name: "a named database in memory", url: "sqlite://file?mode=memory"},
		{name: "memory beside another parameter", url: "sqlite://dev?mode=memory&_fk=1"},
		{name: "memory with a shared cache", url: "sqlite://shared?mode=memory&cache=shared"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn, err := dbschema.ConnectToDatabase(c.Context(), test.url)
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() { dbschema.CloseAndWarn(conn) })

			c.Assert(conn.SingleSession(), qt.IsTrue)
		})
	}
}

// TestDatabaseConnectionSingleSession_File is the control: a database file is
// reached from any connection, so the same URL opened again reads it.
func TestDatabaseConnectionSingleSession_File(t *testing.T) {
	c := qt.New(t)
	conn, err := dbschema.ConnectToDatabase(c.Context(), atlasurl.SQLiteURLFromPath(filepath.Join(c.TempDir(), "file.db")))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })

	c.Assert(conn.SingleSession(), qt.IsFalse)
}

// TestDatabaseConnectionSingleSession_Nil reads a nil connection as one that
// holds no database of its own, so a caller that holds none may ask.
func TestDatabaseConnectionSingleSession_Nil(t *testing.T) {
	c := qt.New(t)
	var conn *dbschema.DatabaseConnection

	c.Assert(conn.SingleSession(), qt.IsFalse)
}

// TestDatabaseConnectionSharesPool_HappyPath pairs a connection with itself,
// with the session copy WithSession hands its callback, and with the copy
// WithExecutor returns. A private in-memory database is reached through the
// pool that opened it, so a pair sharing one reaches one database.
func TestDatabaseConnectionSharesPool_HappyPath(t *testing.T) {
	c := qt.New(t)
	conn, err := dbschema.ConnectToDatabase(c.Context(), "sqlite://pool?mode=memory")
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	var scopedShares bool

	err = conn.WithSession(c.Context(), func(scoped *dbschema.DatabaseConnection) error {
		scopedShares = scoped.SharesPool(conn)
		return nil
	})

	c.Assert(err, qt.IsNil)
	c.Assert(scopedShares, qt.IsTrue)
	c.Assert(conn.WithExecutor(conn.Writer()).SharesPool(conn), qt.IsTrue)
	c.Assert(conn.SharesPool(conn), qt.IsTrue)
}

// TestDatabaseConnectionSharesPool_FailurePath pairs two opens of one URL,
// which reach two private in-memory databases, and a nil connection.
func TestDatabaseConnectionSharesPool_FailurePath(t *testing.T) {
	c := qt.New(t)
	const memoryURL = "sqlite://pool?mode=memory"
	first, err := dbschema.ConnectToDatabase(c.Context(), memoryURL)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(first) })
	second, err := dbschema.ConnectToDatabase(c.Context(), memoryURL)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(second) })
	var none *dbschema.DatabaseConnection

	c.Assert(first.SharesPool(second), qt.IsFalse)
	c.Assert(first.SharesPool(none), qt.IsFalse)
	c.Assert(none.SharesPool(first), qt.IsFalse)
}

// TestDatabaseConnectionSharesPool_ProviderHappyPath pairs a connection an
// executable provider serves with itself. Such a connection holds no
// database/sql pool, so the provider session is what it shares.
func TestDatabaseConnectionSharesPool_ProviderHappyPath(t *testing.T) {
	c := qt.New(t)
	conn, err := dbschema.ConnectToDatabase(nativeContext(c, &nativeFixture{}), "example://database")
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(conn.Close(), qt.IsNil) })

	c.Assert(conn.SharesPool(conn), qt.IsTrue)
}

// TestDatabaseConnectionSharesPool_ProviderFailurePath pairs two connections a
// provider serves, opened separately, and a provider connection with a SQLite
// one. Neither holds a database/sql pool of its own to share, and the two
// provider sessions are two.
func TestDatabaseConnectionSharesPool_ProviderFailurePath(t *testing.T) {
	c := qt.New(t)
	ctx := nativeContext(c, &nativeFixture{})
	first, err := dbschema.ConnectToDatabase(ctx, "example://database")
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(first.Close(), qt.IsNil) })
	second, err := dbschema.ConnectToDatabase(ctx, "example://database")
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(second.Close(), qt.IsNil) })
	memory, err := dbschema.ConnectToDatabase(c.Context(), "sqlite://pool?mode=memory")
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(memory) })

	c.Assert(first.SharesPool(second), qt.IsFalse)
	c.Assert(first.SharesPool(memory), qt.IsFalse)
	c.Assert(memory.SharesPool(first), qt.IsFalse)
}

// TestDatabaseConnectionSingleSession_UnnamedURI opens a `file:` URI with no
// name. SQLite gives each connection a temporary database of its own, so the
// database lives in the connection's one session, the shared cache
// notwithstanding.
func TestDatabaseConnectionSingleSession_UnnamedURI(t *testing.T) {
	c := qt.New(t)
	conn, err := dbschema.ConnectToDatabase(c.Context(), "sqlite:file:?cache=shared")
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })

	c.Assert(conn.SingleSession(), qt.IsTrue)
}

// TestConnectToDatabase_FailurePathRefusesARepeatedMode opens SQLite URLs that
// give mode twice. SQLite applies the last, and the connector would decide
// whether the database lives in memory by the first, so the open is refused.
func TestConnectToDatabase_FailurePathRefusesARepeatedMode(t *testing.T) {
	for _, dbURL := range []string{
		"sqlite:file:x?mode=rwc&mode=memory&cache=shared",
		"sqlite://x?mode=memory&mode=rwc",
	} {
		t.Run(dbURL, func(t *testing.T) {
			c := qt.New(t)
			c.Chdir(c.TempDir())

			conn, err := dbschema.ConnectToDatabase(c.Context(), dbURL)

			c.Assert(err, qt.ErrorIs, sqliteurl.ErrRepeatedMode)
			c.Assert(conn, qt.IsNil)
		})
	}
}

func TestSessionBeginTxPreservesRestrictions(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(c.Context(), 5*time.Second)
	defer cancel()
	conn, err := dbschema.ConnectToDatabase(ctx, "sqlite://:memory:")
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	err = conn.WithUntrustedSQLSession(ctx, func(session *dbschema.DatabaseConnection) error {
		tx, beginErr := session.BeginTx(ctx, nil)
		c.Assert(beginErr, qt.IsNil)
		_, attachErr := tx.ExecContext(ctx, "ATTACH DATABASE ':memory:' AS other")
		c.Assert(attachErr, qt.ErrorMatches, "(?s).*too many attached databases.*")
		return tx.Rollback()
	})
	c.Assert(err, qt.IsNil)
}

func TestWithExecutorBorrowsPoolAndReadsTransaction(t *testing.T) {
	for _, test := range []struct{ name, url string }{
		{"memory", "sqlite://:memory:"},
		{"file", atlasurl.SQLiteURLFromPath(filepath.Join(t.TempDir(), "file.db"))},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			ctx, cancel := context.WithTimeout(c.Context(), 5*time.Second)
			defer cancel()
			conn, err := dbschema.ConnectToDatabase(ctx, test.url)
			c.Assert(err, qt.IsNil)
			defer dbschema.CloseAndWarn(conn)
			tx, err := conn.SchemaWriter().BeginTransaction(ctx)
			c.Assert(err, qt.IsNil)
			scoped := conn.WithExecutor(tx)
			_, err = scoped.ExecContext(ctx, "CREATE TABLE tx_rows(id INTEGER)")
			c.Assert(err, qt.IsNil)
			_, err = scoped.ExecContext(ctx, "INSERT INTO tx_rows VALUES(7)")
			c.Assert(err, qt.IsNil)
			var id int
			c.Assert(scoped.QueryRowContext(ctx, "SELECT id FROM tx_rows").Scan(&id), qt.IsNil)
			c.Assert(id, qt.Equals, 7)
			schema, err := scoped.Reader().ReadSchemaContext(ctx)
			c.Assert(err, qt.IsNil)
			c.Assert(schema.Tables, qt.HasLen, 1)
			hidden := conn.WithExecutor(struct{ catalog.SchemaTransaction }{tx})
			c.Assert(hidden.QueryRow("SELECT 1").Scan(&id), qt.ErrorMatches, ".*does not provide a query runner")
			_, err = hidden.Reader().ReadSchemaContext(ctx)
			c.Assert(err, qt.ErrorMatches, ".*does not provide a query runner")
			c.Assert(scoped.Close(), qt.IsNil)
			c.Assert(tx.Commit(), qt.IsNil)
			c.Assert(conn.QueryRowContext(ctx, "SELECT id FROM tx_rows").Scan(&id), qt.IsNil)
		})
	}
}
