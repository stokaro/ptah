//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	_ "github.com/jackc/pgx/v5/stdlib" // registers the pgx driver for database/sql

	"ptah.run/internal/dbtarget"
)

// TestInferencePlanCountsAFilteredSourceE2E is the other side of the agent
// surface's rule (stokaro/ptah#7658): the operator who runs `ptah inference
// plan` chose the specification, so its source.filter runs and the count is
// measured.
func TestInferencePlanCountsAFilteredSourceE2E(t *testing.T) {
	dbURL := dbtarget.URL(t, dbtarget.TimescaleDB)
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	adminDB, err := sql.Open("pgx", dbURL)
	c.Assert(err, qt.IsNil)
	defer adminDB.Close()

	name := fmt.Sprintf("ptah_plan_filter_%d", time.Now().UnixNano())
	createE2EDatabase(c, ctx, adminDB, name)
	defer dropE2EDatabase(c, context.Background(), adminDB, name)

	dbName := replaceDatabaseName(c, dbURL, name)
	db, err := sql.Open("pgx", dbName)
	c.Assert(err, qt.IsNil)
	defer db.Close()
	seedCLIArticles(c, ctx, db)

	spec := defaultCLISpec("http://127.0.0.1:9/v1")
	spec.filter = "id > 1"

	output := runInference(c, ctx, "plan", "--spec", writeCLISpecFrom(c, spec), "--db-url", dbName)

	c.Assert(output, qt.Contains, "source.estimated_rows = 2 (measured)")
}
