//go:build integration

package generator_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/dbtarget"
	"ptah.run/migration/generator"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

// checkpointDataTableHistory creates t_owner in the default schema, whose
// serial id creates t_owner_id_seq, and app.notes, whose id draws from that
// sequence too. app.notes takes the first value, so t_owner holds the largest.
const checkpointDataTableHistory = "CREATE SCHEMA app;\n" +
	"CREATE TABLE t_owner (id serial PRIMARY KEY, v text);\n" +
	"CREATE TABLE app.notes (id integer PRIMARY KEY DEFAULT nextval('public.t_owner_id_seq'), body text);\n" +
	"INSERT INTO app.notes (body) VALUES ('n');\n" +
	"INSERT INTO t_owner (v) VALUES ('a'), ('b');\n"

// A checkpoint over --schemas app,public carries the rows of a table in the
// default schema however the table is named: schema.table, as --help offers
// it, or the bare name. The read records no schema for a table of the schema
// unqualified names resolve to, so without matching the qualified spelling to
// it the checkpoint refuses `public.t_owner` with "bootstrap table
// public.t_owner does not exist at this version", and the sequence both
// tables draw from is moved past app.notes' id alone, so the next t_owner row
// collides with one the checkpoint carried. The rows, and the id the next
// t_owner row takes, are read back from a fresh database the checkpoint was
// applied to.
func TestCheckpointCarriesADefaultSchemaTableByEitherNameLive(t *testing.T) {
	for _, spelling := range []string{"public.t_owner", "t_owner"} {
		t.Run(spelling, func(t *testing.T) {
			c := qt.New(t)
			ctx := c.Context()
			adminURL := dbtarget.URL(c, dbtarget.PostgreSQL)
			admin, err := dbschema.ConnectToDatabase(ctx, adminURL)
			c.Assert(err, qt.IsNil)
			defer dbschema.CloseAndWarn(admin)
			shadowURL, shadowDatabase := createGeneratorTestPostgres(c, admin, adminURL, "ptah_data_shadow")
			defer dropGeneratorTestPostgres(c, admin, shadowDatabase)
			freshURL, freshDatabase := createGeneratorTestPostgres(c, admin, adminURL, "ptah_data_fresh")
			defer dropGeneratorTestPostgres(c, admin, freshDatabase)
			history := c.TempDir()
			writeBinaryCheckpointFile(c, filepath.Join(history, "0000000001_tables.up.sql"), checkpointDataTableHistory)
			writeBinaryCheckpointFile(c, filepath.Join(history, "0000000001_tables.down.sql"), "SELECT 1;\n")

			upSQL, downSQL, err := generator.GenerateCheckpointFromShadow(ctx, generator.CheckpointFromShadowOptions{
				Runtime:           must.Must(builtin.New()),
				ShadowDatabaseURL: shadowURL,
				MigrationsDir:     history,
				Schemas:           []string{"app", "public"},
				DataTables:        []string{spelling, "app.notes"},
			})
			c.Assert(err, qt.IsNil)
			checkpoint := c.TempDir()
			writeBinaryCheckpointFile(c, filepath.Join(checkpoint, migrationfile.CheckpointFileName(2, "snapshot", "up")), upSQL)
			writeBinaryCheckpointFile(c, filepath.Join(checkpoint, migrationfile.CheckpointFileName(2, "snapshot", "down")), downSQL)
			fresh, err := dbschema.ConnectToDatabase(ctx, freshURL)
			c.Assert(err, qt.IsNil)
			defer dbschema.CloseAndWarn(fresh)
			mig, err := migrator.NewFSMigrator(fresh, os.DirFS(checkpoint))
			c.Assert(err, qt.IsNil)
			c.Assert(mig.MigrateUp(ctx), qt.IsNil, qt.Commentf("checkpoint:\n%s", upSQL))

			c.Assert(readCheckpointRows(c, fresh, "SELECT id, v FROM public.t_owner ORDER BY id"),
				qt.DeepEquals, []string{"2 a", "3 b"})
			c.Assert(readCheckpointRows(c, fresh, "SELECT id, body FROM app.notes ORDER BY id"),
				qt.DeepEquals, []string{"1 n"})
			var next int64
			c.Assert(fresh.QueryRowContext(ctx, "INSERT INTO t_owner (v) VALUES ('next') RETURNING id").Scan(&next),
				qt.IsNil, qt.Commentf("checkpoint:\n%s", upSQL))
			c.Assert(next, qt.Equals, int64(4))
		})
	}
}

// readCheckpointRows runs query, which selects an id and a text column, and
// answers each row as "id text".
func readCheckpointRows(c *qt.C, conn *dbschema.DatabaseConnection, query string) []string {
	c.Helper()
	rows, err := conn.QueryContext(c.Context(), query)
	c.Assert(err, qt.IsNil)
	defer rows.Close()
	var got []string
	for rows.Next() {
		var id int64
		var text string
		c.Assert(rows.Scan(&id, &text), qt.IsNil)
		got = append(got, fmt.Sprintf("%d %s", id, text))
	}
	c.Assert(rows.Err(), qt.IsNil)
	return got
}
