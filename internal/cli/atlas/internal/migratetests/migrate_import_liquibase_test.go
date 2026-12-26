package migratetests_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/cli/atlas/internal/atlastest"
)

// TestCompatMigrateImport_LiquibaseConventionalRoundTrip covers the command
// boundary that exposed #1241 item 8. The mixed source is discriminating: the
// old converter imported only 1_numbered.sql and silently skipped changelog.sql.
// The destination must validate and apply as Atlas format without any foreign
// format query, proving that the adapter emitted a self-contained Atlas
// directory rather than another Liquibase directory under new names.
func TestCompatMigrateImport_LiquibaseConventionalRoundTrip(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	source := filepath.Join(root, "source")
	target := filepath.Join(root, "target")
	dbPath := filepath.Join(root, "apply.db")
	writeConvertedApplyDir(c, source, map[string]string{
		"1_numbered.sql": `--liquibase formatted sql
--changeset numbered:first
CREATE TABLE numbered_table (id INTEGER PRIMARY KEY);
--rollback DROP TABLE numbered_table;
`,
		"changelog.sql": `--liquibase formatted sql
--changeset conventional:second
CREATE TABLE conventional_table (id INTEGER PRIMARY KEY);
--rollback DROP TABLE conventional_table;
`,
	})

	stdout, stderr, err := compatImport(source, target, "liquibase")

	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
	c.Assert(stdout, qt.Equals, "")
	// Each changeset carries a --rollback line an Atlas single-file
	// migration cannot hold, so the import names each one with its file,
	// the numbered one and the conventional one alike (stokaro/ptah#3116,
	// stokaro/ptah#3753).
	c.Assert(stderr, qt.Equals, "warning: an Atlas migration holds no rollback, so the rollbacks of these 2 "+
		"changesets were not imported:\n  1_numbered.sql numbered:first\n  changelog.sql conventional:second\n")
	_, statErr := os.Stat(filepath.Join(target, "01_numbered_first.sql"))
	c.Assert(statErr, qt.IsNil)
	_, statErr = os.Stat(filepath.Join(target, "02_conventional_second.sql"))
	c.Assert(statErr, qt.IsNil)
	_, statErr = os.Stat(filepath.Join(target, "atlas.sum"))
	c.Assert(statErr, qt.IsNil)

	validateOut, validateErrOut, validateErr := atlastest.RunCompat(
		"migrate", "validate", "--dir", "file://"+target,
	)
	c.Assert(validateErr, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", validateOut, validateErrOut))
	c.Assert(validateOut, qt.Equals, "")
	c.Assert(validateErrOut, qt.Equals, "")

	applyOut, applyErrOut, applyErr := compatApply(target, dbPath)
	c.Assert(applyErr, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", applyOut, applyErrOut))
	c.Assert(atlastest.SqliteTableCount(c, dbPath, "numbered_table"), qt.Equals, 1)
	c.Assert(atlastest.SqliteTableCount(c, dbPath, "conventional_table"), qt.Equals, 1)
	c.Assert(atlastest.SqliteAtlasRevisionVersions(c, dbPath), qt.DeepEquals, []string{"01", "02"})
}

// TestCompatMigrateImport_LiquibasePadsGlobalVersions is the order control for
// a changeset stream that crosses from one digit to two. Without padding,
// atlas.sum orders 10 and 11 before 1; applying the destination then attempts
// step 10 before step 1 creates ordered_steps and fails.
func TestCompatMigrateImport_LiquibasePadsGlobalVersions(t *testing.T) {
	c := qt.New(t)
	root := t.TempDir()
	source := filepath.Join(root, "source")
	target := filepath.Join(root, "target")
	dbPath := filepath.Join(root, "apply.db")
	writeConvertedApplyDir(c, source, map[string]string{
		"changelog.sql": `--liquibase formatted sql
--changeset order:step-1
CREATE TABLE ordered_steps (step INTEGER PRIMARY KEY);
INSERT INTO ordered_steps (step) VALUES (1);
--changeset order:step-2
INSERT INTO ordered_steps (step) VALUES (2);
--changeset order:step-3
INSERT INTO ordered_steps (step) VALUES (3);
--changeset order:step-4
INSERT INTO ordered_steps (step) VALUES (4);
--changeset order:step-5
INSERT INTO ordered_steps (step) VALUES (5);
--changeset order:step-6
INSERT INTO ordered_steps (step) VALUES (6);
--changeset order:step-7
INSERT INTO ordered_steps (step) VALUES (7);
--changeset order:step-8
INSERT INTO ordered_steps (step) VALUES (8);
--changeset order:step-9
INSERT INTO ordered_steps (step) VALUES (9);
--changeset order:step-10
INSERT INTO ordered_steps (step)
SELECT 10 WHERE (SELECT count(*) FROM ordered_steps) = 9;
--changeset order:step-11
INSERT INTO ordered_steps (step)
SELECT 11 WHERE (SELECT count(*) FROM ordered_steps) = 10;
`,
	})

	stdout, stderr, err := compatImport(source, target, "liquibase")

	c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
	c.Assert(stdout, qt.Equals, "")
	c.Assert(stderr, qt.Equals, "")
	_, statErr := os.Stat(filepath.Join(target, "01_order_step_1.sql"))
	c.Assert(statErr, qt.IsNil)
	_, statErr = os.Stat(filepath.Join(target, "09_order_step_9.sql"))
	c.Assert(statErr, qt.IsNil)
	_, statErr = os.Stat(filepath.Join(target, "10_order_step_10.sql"))
	c.Assert(statErr, qt.IsNil)
	_, statErr = os.Stat(filepath.Join(target, "11_order_step_11.sql"))
	c.Assert(statErr, qt.IsNil)
	_, statErr = os.Stat(filepath.Join(target, "1_order_step_1.sql"))
	c.Assert(os.IsNotExist(statErr), qt.IsTrue)

	validateOut, validateErrOut, validateErr := atlastest.RunCompat(
		"migrate", "validate", "--dir", "file://"+target,
	)
	c.Assert(validateErr, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", validateOut, validateErrOut))
	c.Assert(validateOut, qt.Equals, "")
	c.Assert(validateErrOut, qt.Equals, "")

	applyOut, applyErrOut, applyErr := compatApply(target, dbPath)
	c.Assert(applyErr, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", applyOut, applyErrOut))
	c.Assert(applyOut, qt.Contains, "Migrating to version 11 (11 migrations in total):\n")
	c.Assert(applyOut, qt.Contains, "\n  -- 11 migrations\n")
	c.Assert(atlastest.SQLiteRowCount(c, dbPath, "ordered_steps"), qt.Equals, 11)
	// The rows keep the padding the import wrote, as Atlas records them: the
	// width is what makes 09 sort before 10 as a string.
	c.Assert(sqliteAtlasRevisionVersionsNumeric(c, dbPath), qt.DeepEquals, []string{
		"01", "02", "03", "04", "05", "06", "07", "08", "09", "10", "11",
	})
}

func TestCompatMigrateImport_LiquibaseMixedInvalidRefusesBeforeTargetCreation(t *testing.T) {
	c := qt.New(t)
	source, target := importDirs(c)
	writeConvertedApplyDir(c, source, map[string]string{
		"1_headerless.sql": "CREATE TABLE skipped_table (id INTEGER PRIMARY KEY);\n",
		"changelog.sql": `--liquibase formatted sql
--changeset conventional:valid
CREATE TABLE valid_table (id INTEGER PRIMARY KEY);
`,
	})

	stdout, stderr, err := compatImport(source, target, "liquibase")

	c.Assert(err, qt.ErrorMatches, `parse liquibase source file 1_headerless\.sql: no liquibase formatted-SQL changelogs .* found`)
	c.Assert(stdout, qt.Equals, "")
	c.Assert(stderr, qt.Matches, `Error: parse liquibase source file 1_headerless\.sql: no liquibase formatted-SQL changelogs .* found\n`)
	assertNothingImported(c, target)
}

func sqliteAtlasRevisionVersionsNumeric(c *qt.C, dbPath string) []string {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(context.Background(), atlasurl.SQLiteURLFromPath(dbPath))
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	rows, err := conn.QueryContext(
		context.Background(),
		"SELECT version FROM atlas_schema_revisions ORDER BY CAST(version AS INTEGER)",
	)
	c.Assert(err, qt.IsNil)
	defer rows.Close()
	versions := make([]string, 0)
	for rows.Next() {
		var version string
		c.Assert(rows.Scan(&version), qt.IsNil)
		versions = append(versions, version)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return versions
}
