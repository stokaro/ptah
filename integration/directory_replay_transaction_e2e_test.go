//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// A replay of a migration directory onto a dev database runs each file the way
// a replay of applied history runs it: in a transaction of its own, unless the
// file names no mode and a transaction refuses it, and then without one, as
// `--tx-mode none` applies it. The community binary replays the same
// directories, since it runs every file without a transaction; a file a
// transaction accepts keeps its transaction here, so a SET LOCAL in it means
// what it means when it is applied.
//
// The directories:
//   - concurrently: CREATE INDEX CONCURRENTLY beside a CREATE TABLE, which the
//     check before the file's first statement refuses in a transaction.
//   - enumValue: an enum value added and then used through a cast of an
//     expression, which no check before the run can see, and which PostgreSQL
//     refuses in the transaction that added the value (SQLSTATE 55P04). The
//     transaction rolls back and the file runs again without one.
//   - sequence: the same refusal after an insert that took serial value 1,
//     and a later file that refers to row 1. Unless the replay sets the
//     sequence back after the rollback, the second run inserts row 2 and the
//     later foreign key fails (SQLSTATE 23503).
var (
	directoryReplayConcurrently = map[string]string{
		"20260101000000_items.sql": "CREATE TABLE items (id int PRIMARY KEY, name text);\n" +
			"CREATE INDEX CONCURRENTLY items_name ON items (name);\n",
	}
	directoryReplayEnumValue = map[string]string{
		"20260101000000_mood.sql": "CREATE TYPE mood AS ENUM ('sad');\nCREATE TABLE m (v mood);\n",
		"20260102000000_happy.sql": "ALTER TYPE mood ADD VALUE 'happy';\n" +
			"INSERT INTO m VALUES (('hap' || 'py')::mood);\n",
	}
	directoryReplaySequence = map[string]string{
		"20260101000000_items.sql": "CREATE TYPE mood AS ENUM ('sad');\nCREATE TABLE items (id serial PRIMARY KEY, v mood);\n",
		"20260102000000_happy.sql": "INSERT INTO items (v) VALUES ('sad');\nALTER TYPE mood ADD VALUE 'happy';\n" +
			"INSERT INTO items (v) VALUES (('hap' || 'py')::mood);\n",
		"20260103000000_refs.sql": "CREATE TABLE refs (item_id int NOT NULL REFERENCES items (id));\nINSERT INTO refs VALUES (1);\n",
	}
)

// The desired state each directory replays to.
const (
	directoryReplayConcurrentlySchema = "CREATE TABLE items (id int PRIMARY KEY, name text);\nCREATE INDEX items_name ON items (name);\n"
	directoryReplayEnumValueSchema    = "CREATE TYPE mood AS ENUM ('sad', 'happy');\nCREATE TABLE m (v mood);\n"
	directoryReplaySequenceSchema     = "CREATE TYPE mood AS ENUM ('sad', 'happy');\n" +
		"CREATE TABLE items (id serial PRIMARY KEY, v mood);\n" +
		"CREATE TABLE refs (item_id int NOT NULL REFERENCES items (id));\n"
)

// directoryReplayHeldTables lists the tables of the dev database's public
// schema.
const directoryReplayHeldTables = "SELECT COALESCE(string_agg(table_name, ',' ORDER BY table_name), '') " +
	"FROM information_schema.tables WHERE table_schema = 'public'"

// writeDirectoryReplayProject writes files as an Atlas migration directory with
// its atlas.sum, and schema as the desired state beside it.
func writeDirectoryReplayProject(c *qt.C, files map[string]string, schema string) (dir, schemaPath string) {
	c.Helper()
	root := c.TempDir()
	dir = filepath.Join(root, "migrations")
	c.Assert(os.MkdirAll(dir, 0o750), qt.IsNil)
	for name, body := range files {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600), qt.IsNil) // #nosec G703 -- the path is c.TempDir() plus a constant name
	}
	schemaPath = filepath.Join(root, "schema.sql")
	c.Assert(os.WriteFile(schemaPath, []byte(schema), 0o600), qt.IsNil) // #nosec G703 -- the path is c.TempDir() plus a constant name
	out, err := runCompatVerb("migrate", "hash", "--dir", "file://"+dir)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	return dir, schemaPath
}

var directoryReplayCases = []struct {
	name   string
	files  map[string]string
	schema string
}{
	{name: "CREATE INDEX CONCURRENTLY beside a CREATE TABLE", files: directoryReplayConcurrently, schema: directoryReplayConcurrentlySchema},
	{name: "an enum value added and used", files: directoryReplayEnumValue, schema: directoryReplayEnumValueSchema},
	{name: "a serial value taken before the enum value", files: directoryReplaySequence, schema: directoryReplaySequenceSchema},
}

// TestMigrateDiffReplaysAFileATransactionRefusesE2E_HappyPath replays each
// directory with ptah-compat migrate diff and finds it synced with its desired
// state, where the replay refused the file for running in a transaction.
func TestMigrateDiffReplaysAFileATransactionRefusesE2E_HappyPath(t *testing.T) {
	for _, test := range directoryReplayCases {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir, schema := writeDirectoryReplayProject(c, test.files, test.schema)
			dev, _ := scratchReplayDatabase(c)

			out, err := runCompatVerb("migrate", "diff", "--dir", "file://"+dir,
				"--to", "file://"+schema, "--dev-url", dev, "--dry-run")

			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			c.Assert(out, qt.Contains, "The migration directory is synced with the desired state")
		})
	}
}

// TestMigrationsGenerateReplaysAFileATransactionRefusesE2E_HappyPath is the
// native replay of the same directories: no migration is written.
func TestMigrationsGenerateReplaysAFileATransactionRefusesE2E_HappyPath(t *testing.T) {
	for _, test := range directoryReplayCases {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir, schema := writeDirectoryReplayProject(c, test.files, test.schema)
			dev, _ := scratchReplayDatabase(c)

			out := runPtahNative(c, "migrations", "generate", "--schema-file", schema,
				"--migrations-dir", dir, "--replay", "--dev-url", dev, "--dir-format", "atlas")

			c.Assert(out, qt.Contains, "no migration files generated")
		})
	}
}

// TestMigrateDiffReplaysAFileATransactionRefusesE2E_FailurePath is the
// control: a file whose directive asks for a transaction replays in one, and
// the refusal stands. The dev database keeps nothing of it.
func TestMigrateDiffReplaysAFileATransactionRefusesE2E_FailurePath(t *testing.T) {
	c := qt.New(t)
	files := map[string]string{
		"20260101000000_items.sql": "-- atlas:txmode file\n\n" + directoryReplayConcurrently["20260101000000_items.sql"],
	}
	dir, schema := writeDirectoryReplayProject(c, files, directoryReplayConcurrentlySchema)
	dev, _ := scratchReplayDatabase(c)

	out, err := runCompatVerb("migrate", "diff", "--dir", "file://"+dir,
		"--to", "file://"+schema, "--dev-url", dev, "--dry-run")

	c.Assert(err, qt.IsNotNil, qt.Commentf("%s", out))
	c.Assert(err.Error(), qt.Contains, "cannot run inside a transaction")
	c.Assert(heldColumns(c, dev, directoryReplayHeldTables), qt.Equals, "")
}
