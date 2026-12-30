// Package migrationtest reads SQLite catalogs and revision records in migrator and CLI tests.
package migrationtest

import (
	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
)

// SQLite opens a test database and closes it at the end of the test.
func SQLite(c *qt.C, path string) *dbschema.DatabaseConnection {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), "sqlite://"+path)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	return conn
}

// HasTable checks the live SQLite catalog for a table.
func HasTable(c *qt.C, conn *dbschema.DatabaseConnection, name string) bool {
	c.Helper()
	var count int
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = ?", name).Scan(&count), qt.IsNil)
	return count == 1
}

// AtlasVersions lists every recorded Atlas version in lexical order.
func AtlasVersions(c *qt.C, conn *dbschema.DatabaseConnection) []string {
	c.Helper()
	return versions[string](c, conn, "SELECT version FROM atlas_schema_revisions ORDER BY version")
}

// RecordedVersions includes failed migrations.
func RecordedVersions(c *qt.C, conn *dbschema.DatabaseConnection) []int64 {
	c.Helper()
	return versions[int64](c, conn, "SELECT version FROM schema_migrations ORDER BY version")
}

// AppliedVersions lists only successfully applied native migrations.
func AppliedVersions(c *qt.C, conn *dbschema.DatabaseConnection) []int64 {
	c.Helper()
	return versions[int64](c, conn, "SELECT version FROM schema_migrations WHERE state = 'applied' ORDER BY version")
}

func versions[T string | int64](c *qt.C, conn *dbschema.DatabaseConnection, query string) []T {
	c.Helper()
	rows, err := conn.QueryContext(c.Context(), query)
	c.Assert(err, qt.IsNil)
	defer rows.Close()
	var result []T
	for rows.Next() {
		var version T
		c.Assert(rows.Scan(&version), qt.IsNil)
		result = append(result, version)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return result
}

// CurrentVersion returns the last applied native version, or zero for an empty history.
func CurrentVersion(c *qt.C, path string) int64 {
	c.Helper()
	conn := SQLite(c, path)
	var version int64
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT COALESCE(MAX(version), 0) FROM schema_migrations WHERE state = 'applied'").Scan(&version), qt.IsNil)
	return version
}
