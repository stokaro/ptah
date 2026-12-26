//go:build integration

package importer_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/dbschema"
	"ptah.run/internal/dbtarget"
	"ptah.run/migration/importer"
	"ptah.run/migration/migrator"
)

// migrateImported imports one source file with the named tool's parser and
// returns the migrator that holds the result. The history table and the objects
// the statements in drop name go away before and after the test.
func migrateImported(c *qt.C, engine dbtarget.Engine, tool, source, history string, drop ...string) (*dbschema.DatabaseConnection, *migrator.Migrator) {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), dbtarget.URL(c, engine))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	clean := func() {
		for _, statement := range append(drop, "DROP TABLE IF EXISTS "+history, "DROP TABLE IF EXISTS "+history+"_log") {
			_, err := conn.ExecContext(context.Background(), statement)
			c.Assert(err, qt.IsNil)
		}
	}
	clean()
	c.Cleanup(clean)

	from, out := c.TempDir(), c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(from, "1_source.sql"), []byte(source), 0o600), qt.IsNil)
	_, err = importer.Import(c.Context(), os.DirFS(from), must.Must(importer.ParserByName(tool)), out, importer.Options{})
	c.Assert(err, qt.IsNil)
	migrations, err := migrator.NewFSMigrator(conn, os.DirFS(out))
	c.Assert(err, qt.IsNil)
	return conn, migrations.WithMigrationsTable("", history)
}

// TestGooseImport_BlocksWithoutASemicolonAreStatementsOfTheirOwn runs a routine
// body Goose wraps in StatementBegin and StatementEnd. Joined with the statement
// after it, the procedure is a syntax error on both servers. The migration runs
// without a transaction, because Ptah asks for that where a file defines a
// procedure on these servers.
func TestGooseImport_BlocksWithoutASemicolonAreStatementsOfTheirOwn(t *testing.T) {
	const source = `-- +goose NO TRANSACTION
-- +goose Up
-- +goose StatementBegin
CREATE PROCEDURE goose_block_p()
BEGIN
  SELECT 1;
  SELECT 2;
END
-- +goose StatementEnd
CREATE TABLE goose_block_t (id int);

-- +goose Down
-- +goose StatementBegin
DROP PROCEDURE goose_block_p
-- +goose StatementEnd
DROP TABLE goose_block_t;
`
	for _, test := range []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "mysql", engine: dbtarget.MySQL},
		{name: "mariadb", engine: dbtarget.MariaDB},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn, migrations := migrateImported(c, test.engine, "goose", source, "goose_block_migrations",
				"DROP PROCEDURE IF EXISTS goose_block_p", "DROP TABLE IF EXISTS goose_block_t")
			objects := func() (count int) {
				c.Assert(conn.QueryRowContext(c.Context(), `SELECT
					(SELECT count(*) FROM information_schema.routines WHERE routine_schema = DATABASE() AND routine_name = 'goose_block_p') +
					(SELECT count(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = 'goose_block_t')`,
				).Scan(&count), qt.IsNil)
				return count
			}

			c.Assert(migrations.MigrateUp(c.Context()), qt.IsNil)
			c.Assert(objects(), qt.Equals, 2)

			c.Assert(migrations.MigrateDownTo(c.Context(), 0), qt.IsNil)
			c.Assert(objects(), qt.Equals, 0)
		})
	}
}

// TestDbmateImport_RollsTheLastPairBackFirst runs a file with two pairs of
// sections. The second table refers to the first, so the server refuses a
// rollback in file order.
func TestDbmateImport_RollsTheLastPairBackFirst(t *testing.T) {
	c := qt.New(t)
	const source = `--migrate:up
CREATE TABLE dbmate_pair_a (id int PRIMARY KEY)
--migrate:down
DROP TABLE dbmate_pair_a
--migrate:up
CREATE TABLE dbmate_pair_b (id int REFERENCES dbmate_pair_a (id));
--migrate:down
DROP TABLE dbmate_pair_b
`
	conn, migrations := migrateImported(c, dbtarget.PostgreSQL, "dbmate", source, "dbmate_pair_migrations",
		"DROP TABLE IF EXISTS dbmate_pair_b", "DROP TABLE IF EXISTS dbmate_pair_a")
	tables := func() (count int) {
		c.Assert(conn.QueryRowContext(c.Context(), `SELECT count(*) FROM information_schema.tables
			WHERE table_schema = current_schema() AND table_name IN ('dbmate_pair_a', 'dbmate_pair_b')`).Scan(&count), qt.IsNil)
		return count
	}

	c.Assert(migrations.MigrateUp(c.Context()), qt.IsNil)
	c.Assert(tables(), qt.Equals, 2)

	c.Assert(migrations.MigrateDownTo(c.Context(), 0), qt.IsNil)
	c.Assert(tables(), qt.Equals, 0)
}
