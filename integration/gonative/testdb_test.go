//go:build integration

package gonative_test

import (
	"database/sql"
	"testing"

	"ptah.run/internal/dbtarget"
)

// requireReachableEngine resolves an engine's driver-form address and proves
// it answers before a test runs against it.
//
// It goes through internal/dbtarget rather than reading a variable, so a run
// configured with the canonical spelling is exercised rather than skipped.
// Reading the environment directly would rest on dbtarget answering only with
// the address ptah connects with -- which carries a scheme go-sql-driver/mysql
// reads as part of the username and pgx does not parse at all. DriverDSN
// answers with the driver's own form, so there is no such reason.
func requireReachableEngine(t *testing.T, engine dbtarget.Engine, driverName, databaseName string) string {
	t.Helper()
	return probeReachable(t, dbtarget.DriverDSN(t, engine), driverName, databaseName, engine.String())
}

// probeReachable opens dsn and pings it, so a configured but unreachable
// database fails the run rather than letting the test report against nothing.
func probeReachable(t *testing.T, dsn, driverName, databaseName, source string) string {
	t.Helper()

	db, err := sql.Open(driverName, dsn)
	if err != nil {
		t.Fatalf("%s is set but %s database open failed: %v", source, databaseName, err)
	}
	defer db.Close()

	if err := db.Ping(); err != nil {
		t.Fatalf("%s is set but %s database ping failed: %v", source, databaseName, err)
	}
	return dsn
}
