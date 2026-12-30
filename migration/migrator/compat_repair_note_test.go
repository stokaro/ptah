package migrator_test

import (
	"path/filepath"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/clisurface"
	"ptah.run/internal/migrationtest"
	"ptah.run/migration/migrator"
)

// compatRepairNote is what a refusal adds, on ptah-compat, after the `ptah
// migrations repair` command it names.
const compatRepairNote = "; ptah-compat has no repair verb, so run the repair with the ptah binary"

// TestMigrateUpAllowDirty_NamesWhoRunsTheRepair resumes a dirty revision whose
// recorded failure leaves the resume to a repair. Under the compatibility
// surface the refusal says the ptah binary runs the repair it names; under
// the native surface it ends at the command.
func TestMigrateUpAllowDirty_NamesWhoRunsTheRepair(t *testing.T) {
	tests := []struct {
		name    string
		surface clisurface.Surface
		failure string
		applied int
		want    string
	}{
		{
			name:    "an unknown outcome, ptah-compat",
			surface: clisurface.Compat,
			failure: "statement execution outcome is unknown after process interruption",
			applied: 1,
			want: `(?s).*migration 2 cannot resume automatically: the outcome of statement 2 is unknown; inspect the ` +
				`database: if it kept nothing of statement 2, use 'ptah migrations repair --version 2 --resume-from 2 ` +
				`--force' to run the statement again; if the statement did its work, or once you have finished it by ` +
				`hand, use 'ptah migrations repair --version 2 --force'` + compatRepairNote + `$`,
		},
		{
			name:    "an unknown outcome, ptah",
			surface: clisurface.Native,
			failure: "statement execution outcome is unknown after process interruption",
			applied: 1,
			want: `(?s).*migration 2 cannot resume automatically: the outcome of statement 2 is unknown; inspect the ` +
				`database: if it kept nothing of statement 2, use 'ptah migrations repair --version 2 --resume-from 2 ` +
				`--force' to run the statement again; if the statement did its work, or once you have finished it by ` +
				`hand, use 'ptah migrations repair --version 2 --force'$`,
		},
		{
			name:    "a rollback that left statements, ptah-compat",
			surface: clisurface.Compat,
			failure: "the rollback of the migration's transaction may have left some statements in place",
			want: `(?s).*migration 2 cannot resume automatically: the rollback of its transaction may have left some ` +
				`statements in place; inspect the database, then use 'ptah migrations repair --version 2 --resume-from 1 ` +
				`--force' to run the migration again if nothing of it stayed, or 'ptah migrations repair --version 2 ` +
				`--force' once you have finished it yourself` + compatRepairNote + `$`,
		},
		{
			name:    "a rollback that left statements, recorded by a released ptah",
			surface: clisurface.Native,
			failure: "the rollback of the migration's transaction left some statements in place and undid others",
			want: `(?s).*migration 2 cannot resume automatically: the rollback of its transaction may have left some ` +
				`statements in place; inspect the database, then use 'ptah migrations repair --version 2 --resume-from 1 ` +
				`--force' to run the migration again if nothing of it stayed, or 'ptah migrations repair --version 2 ` +
				`--force' once you have finished it yourself$`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dbPath := filepath.Join(c.TempDir(), "dirty.db")
			conn, failing := newDirtyRetryMigrator(
				c, dbPath, dirtyRetryFailingUp, migrator.MigrationTxModeFile, migrator.RevisionTableFormatPtah,
			)
			c.Assert(failing.MigrateUp(c.Context()), qt.IsNotNil)
			_, err := conn.ExecContext(c.Context(),
				`UPDATE schema_migrations SET error = ?, applied = ? WHERE version = 2`, test.failure, test.applied)
			c.Assert(err, qt.IsNil)
			_, fixed := newDirtyRetryMigrator(
				c, dbPath, dirtyRetryFixedUp, migrator.MigrationTxModeFile, migrator.RevisionTableFormatPtah,
			)

			err = fixed.MigrateUpWithOptions(clisurface.With(c.Context(), test.surface),
				migrator.MigrateUpOptions{AllowDirty: true})

			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(migrationtest.HasTable(c, conn, "pets"), qt.IsFalse)
		})
	}
}

// TestRepeatableRefusals_NameWhoRunsTheRepair covers the two refusals that
// name `ptah migrations repair --repeatable`: a dirty record no file carries,
// and a rollback over recorded repeatable migrations. Under the compatibility
// surface each says the ptah binary runs the repair.
func TestRepeatableRefusals_NameWhoRunsTheRepair(t *testing.T) {
	t.Run("a dirty record no file carries, ptah-compat", func(t *testing.T) {
		c := qt.New(t)
		dbPath := filepath.Join(c.TempDir(), "app.db")
		_, err := runRepeatableUp(c, dbPath, repeatableFiles(map[string]string{"R__user_names.sql": repeatableFailingUp}),
			migrator.MigrateUpOptions{})
		c.Assert(err, qt.ErrorAs, new(*migrator.RepeatableMigrationError))
		_, mig := openRepeatableMigrator(c, dbPath, repeatableFiles(map[string]string{"R__other.sql": repeatableAuditUp}))

		err = mig.MigrateUpWithOptions(clisurface.With(c.Context(), clisurface.Compat),
			migrator.MigrateUpOptions{AllowDirty: true})

		c.Assert(err, qt.ErrorAs, new(*migrator.DirtyRepeatableError))
		c.Assert(err, qt.ErrorMatches, `(?s)repeatable migrations did not finish: user_names .*`+
			`remove its row from "schema_migrations_repeatable" with 'ptah migrations repair --repeatable user_names'`+
			compatRepairNote+`$`)
		c.Assert(repeatableAudit(c, dbPath), qt.HasLen, 0)
	})

	t.Run("a rollback over recorded repeatables, ptah-compat", func(t *testing.T) {
		c := qt.New(t)
		dbPath := filepath.Join(c.TempDir(), "app.db")
		_, err := runRepeatableUp(c, dbPath, repeatableFiles(map[string]string{"R__user_names.sql": repeatableViewUp}),
			migrator.MigrateUpOptions{})
		c.Assert(err, qt.IsNil)
		_, mig := openRepeatableMigrator(c, dbPath, repeatableFiles(nil))

		err = mig.MigrateDownTo(clisurface.With(c.Context(), clisurface.Compat), 0)

		c.Assert(err, qt.ErrorAs, new(*migrator.RepeatableRollbackError))
		c.Assert(err, qt.ErrorMatches, `(?s)cannot roll back: this database records repeatable migrations user_names, .*`+
			`'ptah migrations repair --repeatable <identity> --force' and roll back again, or roll forward with a new `+
			`migration instead`+compatRepairNote+`$`)
		c.Assert(migrationtest.HasTable(c, migrationtest.SQLite(c, dbPath), "users"), qt.IsTrue)
	})
}

// TestMigrateUpOwnTransactions_UnknownOutcome_NamesWhoRunsTheRepair is
// [TestMigrateUpOwnTransactions_UnknownOutcome_FailurePath] under the
// compatibility surface: the advice for a directory written for a runner that
// wraps nothing ends with the repair, and then with who runs it.
func TestMigrateUpOwnTransactions_UnknownOutcome_NamesWhoRunsTheRepair(t *testing.T) {
	c := qt.New(t)
	conn, err := dbschema.ConnectToDatabase(c.Context(), "sqlite://"+filepath.Join(c.TempDir(), "own.db"))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(conn.Close(), qt.IsNil) })
	files := fstest.MapFS{
		"0000000001_users.up.sql":   {Data: []byte("CREATE TABLE users (id INTEGER PRIMARY KEY);\n")},
		"0000000001_users.down.sql": {Data: []byte("DROP TABLE users;\n")},
		"0000000002_pets.up.sql": {
			Data: []byte("CREATE TABLE pets (id INTEGER PRIMARY KEY);\nINSERT INTO missing VALUES (1);\n"),
		},
		"0000000002_pets.down.sql": {Data: []byte("DROP TABLE pets;\n")},
	}
	failing, err := migrator.NewFSMigrator(conn, files, migrator.WithOwnTransactions())
	c.Assert(err, qt.IsNil)
	c.Assert(failing.MigrateUp(c.Context()), qt.ErrorMatches, `(?s).*no such table: missing.*`)
	markStatementOutcomeUnknown(c, conn, 2)
	markAppliedStatements(c, conn, 2, 1)
	retry, err := migrator.NewFSMigrator(conn, files, migrator.WithOwnTransactions())
	c.Assert(err, qt.IsNil)

	err = retry.MigrateUpWithOptions(clisurface.With(c.Context(), clisurface.Compat),
		migrator.MigrateUpOptions{AllowDirty: true})

	c.Assert(err, qt.ErrorMatches, `(?s).*migration 2 cannot resume automatically: the outcome of statement 2 is `+
		`unknown; inspect the database: if it took effect, nothing is left to run; if it `+
		`did not, run statements 2 to 2 by hand; then record the migration applied with `+
		`'ptah migrations repair --version 2 --force'`+compatRepairNote+`$`)
}

// TestMigrateUpAllowDirty_ChangedFile_NamesWhoRunsTheRepair resumes a dirty
// revision whose file gained a statement after the run that failed in it.
// Under the compatibility surface the refusal says the ptah binary runs the
// repair it names; under the native surface it ends at the command.
func TestMigrateUpAllowDirty_ChangedFile_NamesWhoRunsTheRepair(t *testing.T) {
	const refusal = `(?s).*migration 2 cannot resume automatically: the previous attempt applied 1 of 2 statements ` +
		`but the file now has 3; inspect the database, then use 'ptah migrations repair --version 2 --force'`
	tests := []struct {
		name    string
		surface clisurface.Surface
		want    string
	}{
		{name: "ptah-compat", surface: clisurface.Compat, want: refusal + compatRepairNote + `$`},
		{name: "ptah", surface: clisurface.Native, want: refusal + `$`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dbPath := filepath.Join(c.TempDir(), "restructured.db")
			conn, failing := newDirtyRetryMigrator(
				c, dbPath, dirtyRetryFailingUp, migrator.MigrationTxModeNone, migrator.RevisionTableFormatPtah,
			)
			c.Assert(failing.MigrateUp(c.Context()), qt.IsNotNil)
			_, restructured := newDirtyRetryMigrator(c, dbPath, "CREATE TABLE audit (id INTEGER PRIMARY KEY);\n"+
				dirtyRetryFixedUp, migrator.MigrationTxModeNone, migrator.RevisionTableFormatPtah)

			err := restructured.MigrateUpWithOptions(clisurface.With(c.Context(), test.surface),
				migrator.MigrateUpOptions{AllowDirty: true})

			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(migrationtest.HasTable(c, conn, "audit"), qt.IsFalse)
		})
	}
}

// TestRepeatableRefusals_NameTheAtlasRevisionTable covers the two refusals
// that name `ptah migrations repair --repeatable` over a migrator that keeps
// the Atlas revision table. Each repair carries --revision-format atlas,
// without which it reads the Ptah record and finds no row for the identity.
func TestRepeatableRefusals_NameTheAtlasRevisionTable(t *testing.T) {
	t.Run("a dirty record no file carries", func(t *testing.T) {
		c := qt.New(t)
		dbPath := filepath.Join(c.TempDir(), "app.db")
		failed := openAtlasRepeatableMigrator(c, dbPath,
			repeatableFiles(map[string]string{"R__user_names.sql": repeatableFailingUp}))
		c.Assert(failed.MigrateUp(c.Context()), qt.ErrorAs, new(*migrator.RepeatableMigrationError))
		mig := openAtlasRepeatableMigrator(c, dbPath,
			repeatableFiles(map[string]string{"R__other.sql": repeatableAuditUp}))

		err := mig.MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{AllowDirty: true})

		c.Assert(err, qt.ErrorAs, new(*migrator.DirtyRepeatableError))
		c.Assert(err, qt.ErrorMatches, `(?s)repeatable migrations did not finish: user_names .*`+
			`remove its row from "atlas_schema_revisions_repeatable" with `+
			`'ptah migrations repair --repeatable user_names --revision-format atlas'$`)
		c.Assert(repeatableAudit(c, dbPath), qt.HasLen, 0)
	})

	t.Run("a rollback over recorded repeatables", func(t *testing.T) {
		c := qt.New(t)
		dbPath := filepath.Join(c.TempDir(), "app.db")
		applied := openAtlasRepeatableMigrator(c, dbPath,
			repeatableFiles(map[string]string{"R__user_names.sql": repeatableViewUp}))
		c.Assert(applied.MigrateUp(c.Context()), qt.IsNil)
		mig := openAtlasRepeatableMigrator(c, dbPath, repeatableFiles(nil))

		err := mig.MigrateDownTo(clisurface.With(c.Context(), clisurface.Compat), 0)

		c.Assert(err, qt.ErrorAs, new(*migrator.RepeatableRollbackError))
		c.Assert(err, qt.ErrorMatches, `(?s)cannot roll back: this database records repeatable migrations user_names, .*`+
			`'ptah migrations repair --repeatable <identity> --force --revision-format atlas' and roll back again, `+
			`or roll forward with a new migration instead`+compatRepairNote+`$`)
		c.Assert(migrationtest.HasTable(c, migrationtest.SQLite(c, dbPath), "users"), qt.IsTrue)
	})
}

// openAtlasRepeatableMigrator is [openRepeatableMigrator] over the Atlas
// revision table.
func openAtlasRepeatableMigrator(c *qt.C, dbPath string, fsys fstest.MapFS) *migrator.Migrator {
	c.Helper()
	_, mig := openRepeatableMigrator(c, dbPath, fsys)
	return mig.WithRevisionTableFormat(migrator.RevisionTableFormatAtlas)
}
