package dbtarget

import (
	"context"
	"fmt"
	"os"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/atlasurl"
)

// Scratch returns a Ptah URL for an empty database owned by the test.
// Register connection cleanup after this call so connections close first.
func Scratch(c *qt.C, engine Engine) string {
	c.Helper()
	return scratch(c, engine, "")
}

// ScratchDSN returns the driver's spelling of a scratch database address.
func ScratchDSN(c *qt.C, engine Engine) string {
	c.Helper()
	return driverForm(engine, Scratch(c, engine))
}

// ScratchWithCharset creates a MySQL-family database with a specific character set.
func ScratchWithCharset(c *qt.C, engine Engine, charset string) string {
	c.Helper()
	c.Assert(charset, qt.Matches, "[a-zA-Z0-9_]+")
	return scratch(c, engine, " CHARACTER SET "+charset)
}

func scratch(c *qt.C, engine Engine, options string) string {
	c.Helper()
	address := URL(c, engine)
	// MySQL and MariaDB grant CREATE and DROP on this prefix only.
	name := fmt.Sprintf("ptah_rt_%d_%d", os.Getpid(), time.Now().UnixNano())
	return createScratch(c, engine, address, name, options)
}

// NamedPostgres creates a database on the specified server for tests that
// also refer to the database by name, such as schema scope comparisons.
func NamedPostgres(c *qt.C, address, name string) string {
	c.Helper()
	c.Assert(name, qt.Matches, "ptah_[a-zA-Z0-9_]+")
	return createScratch(c, PostgreSQL, address, name, "")
}

func createScratch(c *qt.C, engine Engine, address, name, options string) string {
	c.Helper()
	target, err := atlasurl.WithDatabaseName(address, name)
	c.Assert(err, qt.IsNil)
	drop := "DROP DATABASE " + name
	switch engine {
	case PostgreSQL, PostgreSQL16, PostgreSQL13, TimescaleDB, PostgreSQLRealmDev:
		drop += " WITH (FORCE)"
	case CockroachDB, CockroachDB25:
		drop += " CASCADE"
	case ClickHouse, ClickHouse2410:
		drop += " SYNC"
	case SQLServer:
		drop = "ALTER DATABASE " + name + " SET SINGLE_USER WITH ROLLBACK IMMEDIATE; " + drop
	}
	admin, err := dbschema.ConnectToDatabase(c.Context(), address)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(admin.Close(), qt.IsNil) })
	_, err = admin.ExecContext(c.Context(), "CREATE DATABASE "+name+options)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_, err := admin.ExecContext(ctx, drop)
		c.Check(err, qt.IsNil, qt.Commentf("drop scratch database %s", name))
	})
	return target
}
