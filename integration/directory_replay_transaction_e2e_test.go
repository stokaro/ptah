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
//   - cachedSequence: the same history on a sequence that caches 20 values in
//     the session. The first file takes 1, the refused one 2 from the
//     session's cache, which the server does not record, and the later file
//     refers to row 2.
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
	directoryReplayCachedSequence = map[string]string{
		"20260101000000_items.sql": directoryReplaySequence["20260101000000_items.sql"] +
			"ALTER SEQUENCE items_id_seq CACHE 20;\nINSERT INTO items (v) VALUES ('sad');\n",
		"20260102000000_happy.sql": directoryReplaySequence["20260102000000_happy.sql"],
		"20260103000000_refs.sql":  "CREATE TABLE refs (item_id int NOT NULL REFERENCES items (id));\nINSERT INTO refs VALUES (2);\n",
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
	{name: "a serial value the session caches", files: directoryReplayCachedSequence, schema: directoryReplaySequenceSchema},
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

// TestMigrationsValidateAnswersForTheTxModeE2E_HappyPath validates each
// directory with migrations validate --dev-url in a transaction mode that runs
// the refused file without a transaction, as migrations up in that mode
// applies it: tx-mode none, or tx-mode file over a file whose directive names
// none.
func TestMigrationsValidateAnswersForTheTxModeE2E_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		files  map[string]string
		txMode string
	}{
		{name: "CREATE INDEX CONCURRENTLY beside a CREATE TABLE, tx-mode none", files: directoryReplayConcurrently, txMode: "none"},
		{name: "an enum value added and used, tx-mode none", files: directoryReplayEnumValue, txMode: "none"},
		{name: "a serial value taken before the enum value, tx-mode none", files: directoryReplaySequence, txMode: "none"},
		{
			name: "CREATE INDEX CONCURRENTLY in a file that names no transaction, tx-mode file",
			files: map[string]string{
				"20260101000000_items.sql": "-- atlas:txmode none\n\n" + directoryReplayConcurrently["20260101000000_items.sql"],
			},
			txMode: "file",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir, _ := writeDirectoryReplayProject(c, test.files, "")
			dev, _ := scratchReplayDatabase(c)

			out, err := runPtahNativeWithError("migrations", "validate", "--dir", dir, "--dev-url", dev, "--tx-mode", test.txMode)

			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			c.Assert(out, qt.Contains, "OK: migration SQL validated on dev database")
		})
	}
}

// TestMigrationsValidateAnswersForTheTxModeE2E_FailurePath validates each
// directory in the transaction modes that keep the refused file in a
// transaction. migrations up in those modes refuses the file, so the
// validation does, and says how to run it without one. The default is tx-mode
// file, as it is for migrations up.
func TestMigrationsValidateAnswersForTheTxModeE2E_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		files   map[string]string
		args    []string
		wantErr string
	}{
		{
			name:  "CREATE INDEX CONCURRENTLY beside a CREATE TABLE, the default mode",
			files: directoryReplayConcurrently,
			wantErr: "tx-mode file runs migration 20260101000000 in a transaction, which refuses it; " +
				"run it in tx-mode none, or give the file the directive `-- atlas:txmode none`: " +
				"20260101000000_items.sql cannot run inside a transaction",
		},
		{
			name:  "an enum value added and used, tx-mode file",
			files: directoryReplayEnumValue,
			args:  []string{"--tx-mode", "file"},
			wantErr: "tx-mode file runs migration 20260102000000 in a transaction, which refuses it; " +
				"run it in tx-mode none, or give the file the directive `-- atlas:txmode none`: ",
		},
		{
			name:  "a serial value taken before the enum value, tx-mode all",
			files: directoryReplaySequence,
			args:  []string{"--tx-mode", "all"},
			wantErr: "tx-mode all runs migration 20260102000000 in a transaction, which refuses it; " +
				"run it in tx-mode none, or give the file the directive `-- atlas:txmode none`: ",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir, _ := writeDirectoryReplayProject(c, test.files, "")
			dev, _ := scratchReplayDatabase(c)

			out, err := runPtahNativeWithError(append([]string{"migrations", "validate", "--dir", dir, "--dev-url", dev}, test.args...)...)

			c.Assert(err, qt.IsNotNil, qt.Commentf("%s", out))
			c.Assert(out, qt.Contains, test.wantErr)
			c.Assert(out, qt.Not(qt.Contains), "OK: migration SQL validated on dev database")
		})
	}
}

// TestMigrateValidateReplaysAFileATransactionRefusesE2E_HappyPath is the
// compatibility verb, which takes no --tx-mode: it validates each directory as
// the community binary does, replaying the refused file without a transaction.
func TestMigrateValidateReplaysAFileATransactionRefusesE2E_HappyPath(t *testing.T) {
	for _, test := range directoryReplayCases {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir, _ := writeDirectoryReplayProject(c, test.files, "")
			dev, _ := scratchReplayDatabase(c)

			out, err := runCompatVerb("migrate", "validate", "--dir", "file://"+dir, "--dev-url", dev)

			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
		})
	}
}
