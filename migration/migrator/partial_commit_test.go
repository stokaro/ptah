package migrator_test

import (
	"maps"
	"strings"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/migration/migrator"
)

// The up file of these tests inserts several rows with OR FAIL, the one
// statement of SQLite that keeps the rows before the one that broke a
// constraint. Outside a transaction it stands for a CALL or a T-SQL block that
// commits a part of its work and then fails.
const (
	partialSetup   = "CREATE TABLE led (v INTEGER PRIMARY KEY);\n"
	partialFailing = "INSERT INTO led VALUES (1);\n" +
		"INSERT OR FAIL INTO led VALUES (10), (1), (11);\n" +
		"INSERT INTO led VALUES (3);\n"
	partialFixed = "INSERT INTO led VALUES (1);\n" +
		"INSERT OR FAIL INTO led VALUES (10), (11);\n" +
		"INSERT INTO led VALUES (3);\n"
	partialNote     = " (the statement ran outside a transaction and may have committed part of its work)"
	keptNothingNote = " (the database kept nothing of the statement)"
)

type partialRun struct {
	conn   *dbschema.DatabaseConnection
	mode   migrator.MigrationTxMode
	format migrator.RevisionTableFormat
	down   string
}

func newPartialRun(c *qt.C, mode migrator.MigrationTxMode, format migrator.RevisionTableFormat) partialRun {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), "sqlite://"+c.TempDir()+"/partial.db")
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(conn.Close(), qt.IsNil) })
	return partialRun{conn: conn, mode: mode, format: format, down: "DELETE FROM led;\n"}
}

// with is the migrator of a directory whose second up file is up. An empty up
// leaves the second migration out.
func (r partialRun) with(c *qt.C, up string) *migrator.Migrator {
	c.Helper()
	files := fstest.MapFS{
		"0000000001_setup.up.sql":   {Data: []byte(partialSetup)},
		"0000000001_setup.down.sql": {Data: []byte("DROP TABLE led;\n")},
		"0000000002_rows.up.sql":    {Data: []byte(up)},
		"0000000002_rows.down.sql":  {Data: []byte(r.down)},
	}
	maps.DeleteFunc(files, func(name string, _ *fstest.MapFile) bool {
		return up == "" && strings.HasPrefix(name, "0000000002_")
	})
	m, err := migrator.NewFSMigrator(r.conn, files)
	c.Assert(err, qt.IsNil)
	return m.WithTransactionMode(r.mode).WithRevisionTableFormat(r.format)
}

func (r partialRun) retry(c *qt.C, up string) error {
	c.Helper()
	return r.with(c, up).MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{AllowDirty: true})
}

// values are the rows of led in order.
func (r partialRun) values(c *qt.C) []int {
	c.Helper()
	rows, err := r.conn.QueryContext(c.Context(), "SELECT v FROM led ORDER BY v")
	c.Assert(err, qt.IsNil)
	defer rows.Close()
	values := make([]int, 0)
	for rows.Next() {
		var value int
		c.Assert(rows.Scan(&value), qt.IsNil)
		values = append(values, value)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return values
}

// second is the recorded revision of the second migration.
func (r partialRun) second(c *qt.C) migrator.MigrationRevision {
	c.Helper()
	revisions, err := r.with(c, partialFixed).GetRevisions(c.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(revisions, qt.HasLen, 2)
	return revisions[1]
}

var partialFormats = []struct {
	name   string
	format migrator.RevisionTableFormat
	table  string
}{
	{name: "the Ptah table", format: migrator.RevisionTableFormatPtah, table: "schema_migrations"},
	{name: "the Atlas table", format: migrator.RevisionTableFormatAtlas, table: "atlas_schema_revisions"},
}

// TestPartlyCommittedStatement_FailurePath fails in a statement that kept a
// part of its work. The row says so, and neither the next up nor a plain repair
// decides alone what to do with the statement.
func TestPartlyCommittedStatement_FailurePath(t *testing.T) {
	for _, format := range partialFormats {
		t.Run(format.name, func(t *testing.T) {
			c := qt.New(t)
			run := newPartialRun(c, migrator.MigrationTxModeNone, format.format)
			c.Assert(run.with(c, partialFailing).MigrateUp(c.Context()), qt.IsNotNil)
			c.Assert(run.values(c), qt.DeepEquals, []int{1, 10})
			row := run.second(c)
			c.Assert(row.Error, qt.Matches, `(?s).*UNIQUE constraint failed.*`)
			c.Assert(row.Error[len(row.Error)-len(partialNote):], qt.Equals, partialNote)
			c.Assert(run.with(c, partialFixed).RevisionMayHaveCommittedPart(row), qt.IsTrue)

			c.Assert(run.retry(c, partialFixed), qt.ErrorMatches,
				`(?s).*statement 2 can commit part of its work before it fails, and the database may have kept some of it.*`+
					`--resume-from 2.* to run the statement again.*--resume-from 3.*`)
			c.Assert(run.with(c, partialFixed).RepairMigration(c.Context(), migrator.RepairMigrationOptions{Version: 2}),
				qt.ErrorMatches,
				`migration 2 failed in statement 2 of 3, which can commit part of its work before it fails; .*`+
					`--resume-from 2 if it kept nothing of the statement, with --resume-from 3 if the statement did its work .*`)
			c.Assert(run.values(c), qt.DeepEquals, []int{1, 10})
		})

		t.Run(format.name+", a row without a note", func(t *testing.T) {
			c := qt.New(t)
			run := newPartialRun(c, migrator.MigrationTxModeNone, format.format)
			c.Assert(run.with(c, partialFailing).MigrateUp(c.Context()), qt.IsNotNil)
			_, err := run.conn.ExecContext(c.Context(),
				"UPDATE "+format.table+" SET error = 'UNIQUE constraint failed: led.v' WHERE error <> ''")
			c.Assert(err, qt.IsNil)

			c.Assert(run.retry(c, partialFixed), qt.ErrorMatches,
				`(?s).*the statement that failed can commit part of its work before it fails, and the revision does not say what `+
					`the database kept, .* if it kept nothing of statement 2 and of the ones after it, use .*--resume-from 2.* to run `+
					`the file from there; otherwise finish the file yourself, then use .*--force.*`)
			c.Assert(run.with(c, partialFixed).RepairMigration(c.Context(), migrator.RepairMigrationOptions{Version: 2}),
				qt.ErrorMatches,
				`migration 2 failed in a statement that can commit part of its work before it fails, and the revision does not `+
					`say what the database kept; .* rerun with --resume-from 2 if it kept nothing of statement 2 and of the ones `+
					`after it, or with --force alone .*`)
			c.Assert(run.values(c), qt.DeepEquals, []int{1, 10})
		})
	}

	t.Run("a row whose error leaves the outcome open", func(t *testing.T) {
		c := qt.New(t)
		run := newPartialRun(c, migrator.MigrationTxModeNone, migrator.RevisionTableFormatPtah)
		failing := "INSERT INTO led VALUES (1);\nINSERT INTO missing VALUES (2);\n"
		c.Assert(run.with(c, failing).MigrateUp(c.Context()), qt.IsNotNil)
		_, err := run.conn.ExecContext(c.Context(),
			"UPDATE schema_migrations SET error = 'Error 1053 (08S01): Server shutdown in progress' WHERE error <> ''")
		c.Assert(err, qt.IsNil)
		c.Assert(run.second(c).StatementOutcomeUnknown(), qt.IsTrue)

		err = run.retry(c, "INSERT INTO led VALUES (1);\nINSERT INTO led VALUES (2);\n")

		c.Assert(err, qt.ErrorMatches, `(?s).*cannot resume automatically: the error of the statement that failed does not say `+
			`whether it took effect, and the revision does not say what the database kept; .*--resume-from 2 --force.*`)
		c.Assert(run.values(c), qt.DeepEquals, []int{1})
	})

	t.Run("the first statement, plain repair", func(t *testing.T) {
		c := qt.New(t)
		run := newPartialRun(c, migrator.MigrationTxModeNone, migrator.RevisionTableFormatPtah)
		c.Assert(run.with(c, "INSERT OR FAIL INTO led VALUES (10), (10);\n").MigrateUp(c.Context()), qt.IsNotNil)

		err := run.with(c, "INSERT OR FAIL INTO led VALUES (10), (11);\n").
			RepairMigration(c.Context(), migrator.RepairMigrationOptions{Version: 2})

		c.Assert(err, qt.ErrorMatches, `migration 2 failed in statement 1 of 1, which can commit part of its work before it `+
			`fails; .* rerun with --resume-from 1 if it kept nothing of the statement, or with --force alone .*`)
		c.Assert(err, qt.Not(qt.ErrorAs), new(*migrator.RepairNothingAppliedError))
	})

	t.Run("a rollback", func(t *testing.T) {
		c := qt.New(t)
		run := newPartialRun(c, migrator.MigrationTxModeNone, migrator.RevisionTableFormatPtah)
		run.down = "-- +ptah no_transaction\nUPDATE OR FAIL led SET v = 20 + (v > 1);\n"
		up := "INSERT INTO led VALUES (1), (2), (3);\n"
		c.Assert(run.with(c, up).MigrateUp(c.Context()), qt.IsNil)
		c.Assert(run.with(c, up).MigrateDownTo(c.Context(), 1), qt.ErrorMatches, `(?s).*UNIQUE constraint failed.*`)
		c.Assert(run.values(c), qt.DeepEquals, []int{3, 20, 21})

		err := run.with(c, up).RepairMigration(c.Context(), migrator.RepairMigrationOptions{Version: 2})

		c.Assert(err, qt.ErrorMatches, `migration 2 stopped while rolling back in down statement 1 of 1, which can commit `+
			`part of its work before it fails; inspect the database, then rerun with --resume-from 1 if it kept nothing of `+
			`the statement, with --force to record it applied .*`)
		c.Assert(run.second(c).Dirty, qt.IsTrue)
	})
}

// TestRowWithoutANote_FileModeHappyPath fails in the second statement of a file
// that one transaction wraps. The transaction took back every statement, so the
// row counts none of them. Where the row does not say that, the refusal does not
// name the first statement as the one that failed, and its command runs the file
// from there.
func TestRowWithoutANote_FileModeHappyPath(t *testing.T) {
	for _, format := range partialFormats {
		t.Run(format.name, func(t *testing.T) {
			c := qt.New(t)
			run := newPartialRun(c, migrator.MigrationTxModeFile, format.format)
			c.Assert(run.with(c, partialFailing).MigrateUp(c.Context()), qt.IsNotNil)
			_, err := run.conn.ExecContext(c.Context(),
				"UPDATE "+format.table+" SET error = 'UNIQUE constraint failed: led.v' WHERE error <> ''")
			c.Assert(err, qt.IsNil)
			c.Assert(run.second(c).Applied, qt.Equals, 0)
			refused := run.retry(c, partialFixed)
			c.Assert(refused, qt.ErrorMatches, `(?s).* if it kept nothing of statement 1 and of the ones after it, use .*--resume-from 1.*`)
			c.Assert(refused.Error(), qt.Not(qt.Contains), "--resume-from 2")

			err = run.with(c, partialFixed).RepairMigration(c.Context(), migrator.RepairMigrationOptions{Version: 2, ResumeFrom: 1})

			c.Assert(err, qt.IsNil)
			c.Assert(run.values(c), qt.DeepEquals, []int{1, 3, 10, 11})
			c.Assert(run.second(c).Dirty, qt.IsFalse)
		})
	}
}

// TestCorrectedFileWithoutHashes_HappyPath corrects a file whose row has no hash
// of the statements it counts. The refusal of up names a repair that runs the
// rest of the file.
func TestCorrectedFileWithoutHashes_HappyPath(t *testing.T) {
	tests := []struct {
		name, strip string
		format      migrator.RevisionTableFormat
	}{
		{
			name: "the Ptah table", format: migrator.RevisionTableFormatPtah,
			strip: "UPDATE schema_migrations SET checksum = 'of the whole failed file' WHERE version = 2",
		},
		{
			name: "the Atlas table", format: migrator.RevisionTableFormatAtlas,
			strip: "UPDATE atlas_schema_revisions SET partial_hashes = NULL WHERE version = '2'",
		},
	}
	const (
		failing   = "INSERT INTO led VALUES (1);\nINSERT INTO led VALUES (1);\nINSERT INTO led VALUES (3);\n"
		corrected = "INSERT INTO led VALUES (1);\nINSERT INTO led VALUES (2);\nINSERT INTO led VALUES (3);\n"
	)
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			run := newPartialRun(c, migrator.MigrationTxModeNone, test.format)
			c.Assert(run.with(c, failing).MigrateUp(c.Context()), qt.IsNotNil)
			stripped, err := run.conn.ExecContext(c.Context(), test.strip)
			c.Assert(err, qt.IsNil)
			rows, err := stripped.RowsAffected()
			c.Assert(err, qt.IsNil)
			c.Assert(rows, qt.Equals, int64(1))
			repair := migrator.RepairMigrationOptions{Version: 2, ResumeFrom: 2}

			c.Assert(run.retry(c, corrected), qt.ErrorMatches, `(?s).*migration 2 cannot resume automatically: .*; the row counts 1 of 3 `+
				`statements as committed: compare them with what ran and inspect the database, then go on: .*--resume-from 2 --force.*`)
			c.Assert(run.with(c, corrected).RepairMigration(c.Context(), repair), qt.ErrorMatches,
				`(?s)migration 2 cannot resume the migration: .* then rerun with --force --resume-from 2 .*`)
			c.Assert(run.values(c), qt.DeepEquals, []int{1})

			repair.Force = true
			c.Assert(run.with(c, corrected).RepairMigration(c.Context(), repair), qt.IsNil)
			c.Assert(run.values(c), qt.DeepEquals, []int{1, 2, 3})
			c.Assert(run.second(c).Dirty, qt.IsFalse)
		})
	}
}

// TestCorrectedFileWithAnotherHash_FailurePath changes a statement that ran. The
// row proves the change, so no flag lets a resume pass.
func TestCorrectedFileWithAnotherHash_FailurePath(t *testing.T) {
	for _, format := range partialFormats {
		t.Run(format.name, func(t *testing.T) {
			c := qt.New(t)
			run := newPartialRun(c, migrator.MigrationTxModeNone, format.format)
			c.Assert(run.with(c, partialFailing).MigrateUp(c.Context()), qt.IsNotNil)

			err := run.with(c, strings.Replace(partialFixed, "(1)", "(7)", 1)).
				RepairMigration(c.Context(), migrator.RepairMigrationOptions{Version: 2, ResumeFrom: 2, Force: true})

			c.Assert(err, qt.ErrorMatches, `(?s).*the already committed statement prefix changed.*`)
			c.Assert(run.values(c), qt.DeepEquals, []int{1, 10})
		})
	}
}

// TestPartlyCommittedStatement_RepairHappyPath ends the row the way each answer
// of the operator asks for.
func TestPartlyCommittedStatement_RepairHappyPath(t *testing.T) {
	tests := []struct {
		name       string
		byHand     string
		resumeFrom int
		want       []int
	}{
		{
			name: "the statement again", byHand: "DELETE FROM led WHERE v = 10", resumeFrom: 2,
			want: []int{1, 3, 10, 11},
		},
		{
			name: "after the statement", byHand: "INSERT INTO led VALUES (11)", resumeFrom: 3,
			want: []int{1, 3, 10, 11},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			run := newPartialRun(c, migrator.MigrationTxModeNone, migrator.RevisionTableFormatPtah)
			c.Assert(run.with(c, partialFailing).MigrateUp(c.Context()), qt.IsNotNil)
			_, err := run.conn.ExecContext(c.Context(), test.byHand)
			c.Assert(err, qt.IsNil)

			c.Assert(run.with(c, partialFixed).RepairMigration(c.Context(),
				migrator.RepairMigrationOptions{Version: 2, ResumeFrom: test.resumeFrom}), qt.IsNil)

			c.Assert(run.values(c), qt.DeepEquals, test.want)
			c.Assert(run.second(c).Dirty, qt.IsFalse)
		})
	}
}

// TestStatementThatKeptNothing_HappyPath fails in the same statement where the
// database shows that nothing of it stayed. The row says that, so the corrected
// file is applied by the next up. The row then says it whatever the next run's
// transaction mode is.
func TestStatementThatKeptNothing_HappyPath(t *testing.T) {
	const conflict = `(?s).*UNIQUE constraint failed.*`
	tests := []struct {
		name          string
		mode          migrator.MigrationTxMode
		retryMode     migrator.MigrationTxMode
		failing, good string
		wantErr       string
		want          []int
	}{
		{
			name: "the file's transaction took it back", mode: migrator.MigrationTxModeFile,
			retryMode: migrator.MigrationTxModeNone, failing: partialFailing, good: partialFixed, wantErr: conflict,
			want: []int{1, 3, 10, 11},
		},
		{
			name: "the transaction of the run took it back", mode: migrator.MigrationTxModeAll,
			retryMode: migrator.MigrationTxModeNone, failing: "INSERT OR FAIL INTO led VALUES (10), (10);\n",
			good: "INSERT OR FAIL INTO led VALUES (10), (11);\n", wantErr: conflict, want: []int{10, 11},
		},
		{
			name: "the engine refused it before it ran", mode: migrator.MigrationTxModeNone,
			retryMode: migrator.MigrationTxModeNone,
			failing:   "INSERT INTO led VALUES (1);\nINSERT OR FAIL INTO leed VALUES (10), (11);\nINSERT INTO led VALUES (3);\n",
			good:      partialFixed, wantErr: `(?s).*no such table: leed.*`, want: []int{1, 3, 10, 11},
		},
	}
	for _, test := range tests {
		for _, format := range partialFormats {
			t.Run(test.name+", "+format.name, func(t *testing.T) {
				c := qt.New(t)
				run := newPartialRun(c, test.mode, format.format)
				c.Assert(run.with(c, "").MigrateUp(c.Context()), qt.IsNil)
				c.Assert(run.with(c, test.failing).MigrateUp(c.Context()), qt.ErrorMatches, test.wantErr)
				row := run.second(c)
				c.Assert(row.Error[max(len(row.Error)-len(keptNothingNote), 0):], qt.Equals, keptNothingNote)
				c.Assert(run.with(c, partialFixed).RevisionMayHaveCommittedPart(row), qt.IsFalse)
				run.mode = test.retryMode

				c.Assert(run.retry(c, test.good), qt.IsNil)

				c.Assert(run.values(c), qt.DeepEquals, test.want)
			})
		}
	}
}

// TestStatementThatRunsWhole_HappyPath fails in a statement that keeps nothing
// when it fails, which needs no note.
func TestStatementThatRunsWhole_HappyPath(t *testing.T) {
	c := qt.New(t)
	run := newPartialRun(c, migrator.MigrationTxModeNone, migrator.RevisionTableFormatPtah)
	c.Assert(run.with(c, "INSERT INTO led VALUES (1);\nINSERT INTO led VALUES (10), (1);\n").MigrateUp(c.Context()), qt.IsNotNil)
	c.Assert(run.second(c).Error, qt.Not(qt.Matches), `(?s).*\(the .*`)

	c.Assert(run.retry(c, "INSERT INTO led VALUES (1);\nINSERT INTO led VALUES (10), (11);\n"), qt.IsNil)

	c.Assert(run.values(c), qt.DeepEquals, []int{1, 10, 11})
}

// TestRepairUnknownOutcome_ForcedResumeHappyPath lets the operator who looked at
// the database say with --force where to go on after a statement whose outcome is
// unknown.
func TestRepairUnknownOutcome_ForcedResumeHappyPath(t *testing.T) {
	tests := []struct {
		name       string
		resumeFrom int
		want       []int
	}{
		{name: "it left nothing", resumeFrom: 2, want: []int{1, 3, 10, 11}},
		{name: "it did its work", resumeFrom: 3, want: []int{1, 3}},
	}
	for _, test := range tests {
		for _, format := range partialFormats {
			t.Run(test.name+", "+format.name, func(t *testing.T) {
				c := qt.New(t)
				run := newPartialRun(c, migrator.MigrationTxModeNone, format.format)
				c.Assert(run.with(c, partialFailing).MigrateUp(c.Context()), qt.IsNotNil)
				_, err := run.conn.ExecContext(c.Context(), "UPDATE "+format.table+
					" SET error = 'statement execution outcome is unknown after process interruption' WHERE error <> ''")
				c.Assert(err, qt.IsNil)
				_, err = run.conn.ExecContext(c.Context(), "DELETE FROM led WHERE v = 10")
				c.Assert(err, qt.IsNil)
				repair := migrator.RepairMigrationOptions{Version: 2, ResumeFrom: test.resumeFrom}
				c.Assert(run.with(c, partialFixed).RepairMigration(c.Context(), repair), qt.ErrorMatches,
					`migration 2 has an unknown outcome for statement 2 of 3, .* rerun with --force --resume-from 2 if it kept `+
						`nothing of the statement, with --force --resume-from 3 if the statement did its work .*`)
				repair.Force = true

				c.Assert(run.with(c, partialFixed).RepairMigration(c.Context(), repair), qt.IsNil)

				c.Assert(run.values(c), qt.DeepEquals, test.want)
				c.Assert(run.second(c).Dirty, qt.IsFalse)
			})
		}
	}
}

// leftUnknownRun is a run whose failed row says that the rollback of its
// transaction may have left some statements in place.
func leftUnknownRun(c *qt.C) partialRun {
	c.Helper()
	run := newPartialRun(c, migrator.MigrationTxModeNone, migrator.RevisionTableFormatPtah)
	c.Assert(run.with(c, partialFailing).MigrateUp(c.Context()), qt.IsNotNil)
	_, err := run.conn.ExecContext(c.Context(), "UPDATE schema_migrations SET applied = 0, error = "+
		"'the rollback of the migration''s transaction may have left some statements in place' WHERE error <> ''")
	c.Assert(err, qt.IsNil)
	return run
}

// TestRepairLeftUnknown_ForcedResumeFailurePath keeps the refusal for a
// transaction whose rollback may have left some statements in place, because no
// later statement is the one to go on from.
func TestRepairLeftUnknown_ForcedResumeFailurePath(t *testing.T) {
	c := qt.New(t)
	run := leftUnknownRun(c)

	c.Assert(run.with(c, partialFixed).RepairMigration(c.Context(),
		migrator.RepairMigrationOptions{Version: 2, ResumeFrom: 2, Force: true}), qt.ErrorMatches,
		`migration 2 stopped and the rollback of its transaction may have left some statements in place; .* omit --resume-from.*`)
	c.Assert(run.with(c, partialFixed).RepairMigration(c.Context(),
		migrator.RepairMigrationOptions{Version: 2, ResumeFrom: 1}), qt.ErrorMatches, `.* rerun with --force --resume-from 1 if nothing .*`)
	c.Assert(run.with(c, partialFixed).RepairMigration(c.Context(), migrator.RepairMigrationOptions{Version: 2}),
		qt.ErrorMatches, `migration 2 stopped and the rollback of its transaction may have left some statements in place; .* or with --force alone .*`)
}

// TestRepairLeftUnknown_ForcedResumeHappyPath runs the whole file again once an
// operator found that nothing of it stayed.
func TestRepairLeftUnknown_ForcedResumeHappyPath(t *testing.T) {
	c := qt.New(t)
	run := leftUnknownRun(c)
	_, err := run.conn.ExecContext(c.Context(), "DELETE FROM led")
	c.Assert(err, qt.IsNil)

	c.Assert(run.with(c, partialFixed).RepairMigration(c.Context(),
		migrator.RepairMigrationOptions{Version: 2, ResumeFrom: 1, Force: true}), qt.IsNil)

	c.Assert(run.values(c), qt.DeepEquals, []int{1, 3, 10, 11})
	c.Assert(run.second(c).Dirty, qt.IsFalse)
}
