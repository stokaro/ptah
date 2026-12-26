package migratetests_test

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasurl"
	"ptah.run/internal/migratesum"
)

// sourceHistoryRow is a directory in the layout of another tool: two migrations
// that are applied, and a third to go on with.
type sourceHistoryRow struct {
	name   string
	format string
	// applied holds the two applied migrations by the version each records.
	applied map[string]sourceHistoryFile
	next    sourceHistoryFile
}

type sourceHistoryFile struct {
	name string
	body string
}

func sourceHistoryRows() []sourceHistoryRow {
	const (
		first  = "CREATE TABLE first_t (id INTEGER PRIMARY KEY);\n"
		second = "CREATE TABLE second_t (id INTEGER PRIMARY KEY);\n"
		third  = "CREATE TABLE third_t (id INTEGER PRIMARY KEY);\n"
	)
	goose := func(up string) string { return "-- +goose Up\n" + up + "-- +goose Down\nSELECT 1;\n" }
	dbmate := func(up string) string { return "-- migrate:up\n" + up + "-- migrate:down\nSELECT 1;\n" }
	liquibase := func(id, up string) string {
		return "--liquibase formatted sql\n--changeset a:" + id + "\n" + up + "--rollback SELECT 1;\n"
	}
	return []sourceHistoryRow{{
		name: "golang-migrate", format: "golang-migrate",
		applied: map[string]sourceHistoryFile{"1": {"1_a.up.sql", first}, "2": {"2_b.up.sql", second}},
		next:    sourceHistoryFile{"3_c.up.sql", third},
	}, {
		name: "Goose", format: "goose",
		applied: map[string]sourceHistoryFile{"1": {"1_a.sql", goose(first)}, "2": {"2_b.sql", goose(second)}},
		next:    sourceHistoryFile{"3_c.sql", goose(third)},
	}, {
		name: "Goose, a file that runs outside a transaction", format: "goose",
		applied: map[string]sourceHistoryFile{
			"1": {"1_a.sql", "-- +goose NO TRANSACTION\n" + goose(first)},
			"2": {"2_b.sql", goose(second)},
		},
		next: sourceHistoryFile{"3_c.sql", goose(third)},
	}, {
		name: "dbmate", format: "dbmate",
		applied: map[string]sourceHistoryFile{"1": {"1_a.sql", dbmate(first)}, "2": {"2_b.sql", dbmate(second)}},
		next:    sourceHistoryFile{"3_c.sql", dbmate(third)},
	}, {
		name: "Liquibase", format: "liquibase",
		applied: map[string]sourceHistoryFile{"1": {"1_a.sql", liquibase("1", first)}, "2": {"2_b.sql", liquibase("2", second)}},
		next:    sourceHistoryFile{"3_c.sql", liquibase("3", third)},
	}, {
		name: "Flyway", format: "flyway",
		applied: map[string]sourceHistoryFile{"1": {"V1__a.sql", first}, "2": {"V2__b.sql", second}},
		next:    sourceHistoryFile{"V3__c.sql", third},
	}}
}

// sourceHistory is a source directory applied in place on a database of its own.
type sourceHistory struct {
	dir    string
	format string
	dbPath string
}

// applySourceHistory writes files, hashes the directory and applies it.
func applySourceHistory(c *qt.C, format string, files ...sourceHistoryFile) sourceHistory {
	c.Helper()
	history := sourceHistory{dir: filepath.Join(c.TempDir(), "m"), format: format, dbPath: filepath.Join(c.TempDir(), "history.db")}
	c.Assert(os.MkdirAll(history.dir, 0o755), qt.IsNil)
	history.write(c, files...)
	_, stderr, err := history.run("apply")
	c.Assert(err, qt.IsNil, qt.Commentf("stderr: %s", stderr))
	return history
}

// write puts files into the directory and hashes it again.
func (h sourceHistory) write(c *qt.C, files ...sourceHistoryFile) {
	c.Helper()
	for _, file := range files {
		c.Assert(os.WriteFile(filepath.Join(h.dir, file.name), []byte(file.body), 0o600), qt.IsNil)
	}
	_, stderr, err := runCompatExit("migrate", "hash", "--dir", h.dirURL())
	c.Assert(err, qt.IsNil, qt.Commentf("stderr: %s", stderr))
}

func (h sourceHistory) dirURL() string {
	return "file://" + filepath.ToSlash(h.dir) + "?format=" + h.format
}

func (h sourceHistory) run(verb string) (stdout, stderr string, err error) {
	return runCompatExit("migrate", verb, "--dir", h.dirURL(), "--url", atlasurl.SQLiteURLFromPath(h.dbPath))
}

// sumHashes returns the hash atlas.sum records for each file, as the community
// binary writes it into a revision row.
func (h sourceHistory) sumHashes(c *qt.C) map[string]string {
	c.Helper()
	data, err := os.ReadFile(filepath.Join(h.dir, "atlas.sum"))
	c.Assert(err, qt.IsNil)
	sum, err := migratesum.Parse(data)
	c.Assert(err, qt.IsNil)
	hashes := make(map[string]string)
	for _, entry := range sum.Entries {
		hashes[entry.Name] = strings.TrimPrefix(entry.Hash, "h1:")
	}
	return hashes
}

func (h sourceHistory) exec(c *qt.C, statements ...string) {
	c.Helper()
	db, err := sql.Open("sqlite", h.dbPath)
	c.Assert(err, qt.IsNil)
	defer func() { c.Assert(db.Close(), qt.IsNil) }()
	for _, statement := range statements {
		_, err := db.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("statement: %s", statement))
	}
}

// recorded returns the checksum of each revision row by its version.
func (h sourceHistory) recorded(c *qt.C) map[string]string {
	c.Helper()
	db, err := sql.Open("sqlite", h.dbPath)
	c.Assert(err, qt.IsNil)
	defer func() { c.Assert(db.Close(), qt.IsNil) }()
	rows, err := db.QueryContext(c.Context(), "SELECT version, hash FROM atlas_schema_revisions")
	c.Assert(err, qt.IsNil)
	defer rows.Close()
	recorded := make(map[string]string)
	for rows.Next() {
		var version, hash string
		c.Assert(rows.Scan(&version, &hash), qt.IsNil)
		recorded[version] = hash
	}
	c.Assert(rows.Err(), qt.IsNil)
	return recorded
}

func (h sourceHistory) assertUpToDate(c *qt.C) {
	c.Helper()
	stdout, stderr, err := h.run("status")
	c.Assert(err, qt.IsNil, qt.Commentf("status stderr: %s", stderr))
	c.Assert(stdout, qt.Contains, "Migration Status: OK\n")
	stdout, stderr, err = h.run("apply")
	c.Assert(err, qt.IsNil, qt.Commentf("apply stderr: %s", stderr))
	c.Assert(stdout, qt.Equals, "No migration files to execute\n")
}

func sha256Hex(text string) string {
	sum := sha256.Sum256([]byte(text))
	return hex.EncodeToString(sum[:])
}

// updateStatements returns the statements a refusal prints.
func updateStatements(refusal string) []string {
	return slices.DeleteFunc(strings.Split(refusal, "\n"), func(line string) bool {
		return !strings.HasPrefix(line, "UPDATE ")
	})
}

// TestCompatMigrateApply_ContinuesAHistoryOfTheCommunityBinary covers a directory
// the community binary applied in place. Its revision rows hold the hashes of the
// source directory's atlas.sum: measured on v1.3.0 and v1.4.0 for each layout
// here. integration/atlasreference/flywayrevision runs the binary itself.
func TestCompatMigrateApply_ContinuesAHistoryOfTheCommunityBinary(t *testing.T) {
	for _, test := range sourceHistoryRows() {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)
			history := applySourceHistory(c, test.format, slices.Collect(maps.Values(test.applied))...)
			hashes := history.sumHashes(c)
			for version, file := range test.applied {
				history.exec(c, "UPDATE atlas_schema_revisions SET hash = '"+hashes[file.name]+"' WHERE version = '"+version+"'")
			}
			written := history.recorded(c)

			history.assertUpToDate(c)
			c.Assert(history.recorded(c), qt.DeepEquals, written)

			history.write(c, test.next)
			stdout, stderr, err := history.run("apply")
			c.Assert(err, qt.IsNil, qt.Commentf("stderr: %s", stderr))
			c.Assert(stdout, qt.Contains, "Migrating to version 3")
			history.assertUpToDate(c)
		})
	}
}

// TestCompatMigrateApply_RecordsTheSQLOfTheSourceFile pins what a revision row of a
// directory applied in place vouches for: the up SQL as the source file writes it.
// The conversion adds a header or a semicolon to it, and a row that holds the
// checksum of that text matches too.
func TestCompatMigrateApply_RecordsTheSQLOfTheSourceFile(t *testing.T) {
	const create = "CREATE TABLE first_t (id INTEGER PRIMARY KEY)"
	tests := []struct {
		name      string
		format    string
		file      sourceHistoryFile
		source    string
		converted string
	}{{
		name: "Goose, outside a transaction", format: "goose",
		file:      sourceHistoryFile{"1_a.sql", "-- +goose NO TRANSACTION\n-- +goose Up\n" + create + ";\n"},
		source:    create + ";\n",
		converted: "-- atlas:txmode none\n\n" + create + ";\n",
	}, {
		name: "Goose, a statement block without a semicolon", format: "goose",
		file:      sourceHistoryFile{"1_a.sql", "-- +goose Up\n-- +goose StatementBegin\n" + create + "\n-- +goose StatementEnd\n"},
		source:    create + "\n",
		converted: create + ";\n",
	}, {
		name: "dbmate, outside a transaction", format: "dbmate",
		file:      sourceHistoryFile{"1_a.sql", "-- migrate:up transaction:false\n" + create + ";\n"},
		source:    create + ";\n",
		converted: "-- atlas:txmode none\n\n" + create + ";\n",
	}}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)
			history := applySourceHistory(c, test.format, test.file)
			c.Assert(history.recorded(c), qt.DeepEquals, map[string]string{"1": sha256Hex(test.source)})

			history.exec(c, "UPDATE atlas_schema_revisions SET hash = '"+sha256Hex(test.converted)+"'")
			history.assertUpToDate(c)
		})
	}
}

// TestCompatMigrateApply_ChangedAppliedFileNamesTheUpdate covers the way out of the
// refusal of a file that changed after it ran. The refusal prints the statements
// that record the present files, `migrate status` refuses with the same text, and
// after the statements both go on. One applied file has no other way out: `migrate
// set` keeps the row it finds.
func TestCompatMigrateApply_ChangedAppliedFileNamesTheUpdate(t *testing.T) {
	const (
		create = "CREATE TABLE first_t (id INTEGER PRIMARY KEY);\n"
		edited = "CREATE TABLE first_t (id INTEGER PRIMARY KEY, name TEXT);\n"
	)
	tests := []struct {
		name    string
		format  string
		applied []sourceHistoryFile
		edited  sourceHistoryFile
		// updates is the number of rows the edit leaves behind.
		updates int
	}{{
		name: "golang-migrate", format: "golang-migrate",
		applied: []sourceHistoryFile{{"1_a.up.sql", create}},
		edited:  sourceHistoryFile{"1_a.up.sql", edited},
		updates: 1,
	}, {
		name: "Goose", format: "goose",
		applied: []sourceHistoryFile{{"1_a.sql", "-- +goose Up\n" + create}},
		edited:  sourceHistoryFile{"1_a.sql", "-- +goose Up\n" + edited},
		updates: 1,
	}, {
		name: "dbmate", format: "dbmate",
		applied: []sourceHistoryFile{{"1_a.sql", "-- migrate:up\n" + create}},
		edited:  sourceHistoryFile{"1_a.sql", "-- migrate:up\n" + edited},
		updates: 1,
	}, {
		name: "Liquibase", format: "liquibase",
		applied: []sourceHistoryFile{{"1_a.sql", "--liquibase formatted sql\n--changeset a:1\n" + create}},
		edited:  sourceHistoryFile{"1_a.sql", "--liquibase formatted sql\n--changeset a:1\n" + edited},
		updates: 1,
	}, {
		name: "a Flyway version with a quote", format: "flyway",
		applied: []sourceHistoryFile{{"V1'2__a.sql", create}},
		edited:  sourceHistoryFile{"V1'2__a.sql", edited},
		updates: 1,
	}, {
		name: "a native Atlas directory, whose hashes chain", format: "atlas",
		applied: []sourceHistoryFile{{"1_a.sql", create}, {"2_b.sql", "CREATE TABLE second_t (id INTEGER PRIMARY KEY);\n"}},
		edited:  sourceHistoryFile{"1_a.sql", edited},
		updates: 2,
	}}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)
			history := applySourceHistory(c, test.format, test.applied...)
			history.write(c, test.edited)

			_, stderr, err := history.run("apply")
			c.Assert(err, qt.ErrorMatches, `(?s).*checksum mismatch: stored .*Restore that file, or, .*`)
			updates := updateStatements(stderr)
			c.Assert(updates, qt.HasLen, test.updates)

			stdout, stderr, err := history.run("status")
			c.Assert(err, qt.ErrorMatches, `(?s).*checksum mismatch: stored .*`)
			c.Assert(stdout, qt.Equals, "")
			c.Assert(updateStatements(stderr), qt.DeepEquals, updates)

			history.exec(c, updates...)
			history.assertUpToDate(c)
		})
	}
}

// TestCompatMigrateImport_KeepsTheHistoryOfTheSourceDirectory covers a directory
// that was applied in place and is then converted on disk. The converted file runs
// the same SQL, so the history goes on, also where the import adds the header that
// keeps a file out of a transaction.
func TestCompatMigrateImport_KeepsTheHistoryOfTheSourceDirectory(t *testing.T) {
	const create = "CREATE TABLE first_t (id INTEGER PRIMARY KEY);\n"
	tests := []struct {
		name   string
		format string
		file   sourceHistoryFile
	}{
		{name: "golang-migrate", format: "golang-migrate", file: sourceHistoryFile{"1_a.up.sql", create}},
		{
			name: "Goose, outside a transaction", format: "goose",
			file: sourceHistoryFile{"1_a.sql", "-- +goose NO TRANSACTION\n-- +goose Up\n" + create},
		},
		{
			name: "dbmate, outside a transaction", format: "dbmate",
			file: sourceHistoryFile{"1_a.sql", "-- migrate:up transaction:false\n" + create},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)
			history := applySourceHistory(c, test.format, test.file)
			target := filepath.Join(c.TempDir(), "imported")

			_, stderr, err := runCompatExit("migrate", "import",
				"--from", history.dirURL(), "--to", "file://"+filepath.ToSlash(target))
			c.Assert(err, qt.IsNil, qt.Commentf("import stderr: %s", stderr))

			imported := sourceHistory{dir: target, format: "atlas", dbPath: history.dbPath}
			imported.assertUpToDate(c)
		})
	}
}

// lateBaseline is a Flyway history of V1 and V2 whose directory then got the
// baseline B2 and the migration V3. migration holds further attributes of the
// migration block in the project file, whose URL it returns.
func lateBaseline(c *qt.C, migration string) string {
	c.Helper()
	history := applySourceHistory(c, "flyway",
		sourceHistoryFile{"V1__a.sql", "CREATE TABLE first_t (id INTEGER PRIMARY KEY);\n"},
		sourceHistoryFile{"V2__b.sql", "CREATE TABLE second_t (id INTEGER PRIMARY KEY);\n"})
	history.write(c,
		sourceHistoryFile{"B2__b.sql", "CREATE TABLE base_t (id INTEGER PRIMARY KEY);\n"},
		sourceHistoryFile{"V3__c.sql", "CREATE TABLE third_t (id INTEGER PRIMARY KEY);\n"})
	project := filepath.Join(filepath.Dir(history.dir), "atlas.hcl")
	c.Assert(os.WriteFile(project, fmt.Appendf(nil,
		"env \"l\" {\n  url = %q\n  migration {\n    dir = %q\n    format = flyway\n%s  }\n}\n",
		atlasurl.SQLiteURLFromPath(history.dbPath), "file://"+filepath.ToSlash(history.dir), migration), 0o600), qt.IsNil)
	return "file://" + filepath.ToSlash(project)
}

// TestCompatMigrateStatus_ReadsTheOrderOfTheProjectFile covers a Flyway baseline
// added to a database that has a history. An order the project file sets lets
// `migrate apply` run past it, so `migrate status` reports a state.
func TestCompatMigrateStatus_ReadsTheOrderOfTheProjectFile(t *testing.T) {
	for _, order := range []string{"NON_LINEAR", "LINEAR_SKIP"} {
		t.Run(order, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)
			project := lateBaseline(c, "    exec_order = "+order+"\n")

			stdout, stderr, err := runCompatExit("migrate", "status", "--config", project, "--env", "l")
			c.Assert(err, qt.IsNil, qt.Commentf("status stderr: %s", stderr))
			c.Assert(stdout, qt.Contains, "Migration Status: PENDING\n")

			_, stderr, err = runCompatExit("migrate", "apply", "--config", project, "--env", "l")
			c.Assert(err, qt.IsNil, qt.Commentf("apply stderr: %s", stderr))

			_, stderr, err = runCompatExit("migrate", "status", "--config", project, "--env", "l")
			c.Assert(err, qt.IsNil, qt.Commentf("status stderr: %s", stderr))
		})
	}
}

// TestCompatMigrateStatus_RefusesALateBaseline is the same directory under the
// order `migrate apply` has by itself. Both verbs refuse it.
func TestCompatMigrateStatus_RefusesALateBaseline(t *testing.T) {
	for _, test := range []struct{ name, migration string }{
		{name: "no order", migration: ""},
		{name: "LINEAR", migration: "    exec_order = LINEAR\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)
			project := lateBaseline(c, test.migration)
			const refusal = `(?s)B2__b\.sql is a Flyway baseline and this database already has migration history,.*`

			stdout, _, err := runCompatExit("migrate", "status", "--config", project, "--env", "l")
			c.Assert(err, qt.ErrorMatches, refusal)
			c.Assert(stdout, qt.Equals, "")

			_, _, err = runCompatExit("migrate", "apply", "--config", project, "--env", "l")
			c.Assert(err, qt.ErrorMatches, refusal)
		})
	}
}

// TestCompatMigrateStatus_RefusesAnEditedBaselineBesideAMissingFile is the other
// side of a baseline that joins a history late: this one ran here, so its row
// holds the checksum of its own text, and the edit counts although another file
// is missing.
func TestCompatMigrateStatus_RefusesAnEditedBaselineBesideAMissingFile(t *testing.T) {
	for _, verb := range []string{"status", "apply"} {
		t.Run(verb, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)
			history := applySourceHistory(c, "flyway",
				sourceHistoryFile{"B2__b.sql", "CREATE TABLE base_t (id INTEGER PRIMARY KEY);\n"},
				sourceHistoryFile{"V3__c.sql", "CREATE TABLE third_t (id INTEGER PRIMARY KEY);\n"})
			c.Assert(os.Remove(filepath.Join(history.dir, "V3__c.sql")), qt.IsNil)
			history.write(c, sourceHistoryFile{"B2__b.sql", "CREATE TABLE base_t (id INTEGER PRIMARY KEY, name TEXT);\n"})

			_, _, err := history.run(verb)

			c.Assert(err, qt.ErrorMatches, `(?s).*migration 2 checksum mismatch: .*`)
		})
	}
}
