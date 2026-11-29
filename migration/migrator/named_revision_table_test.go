package migrator_test

import (
	"path/filepath"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/clisurface"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

// namedAtlasMigrator is a migrator over the Atlas directory fsys, with the
// provider options given, that keeps the Atlas revision table in the schema it
// was given: main, which SQLite accepts as a qualifier.
func namedAtlasMigrator(c *qt.C, dbPath string, fsys fstest.MapFS, opts ...migrator.FSProviderOption) *migrator.Migrator {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), "sqlite://"+dbPath)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	mig, err := migrator.NewFSMigrator(conn, fsys,
		append([]migrator.FSProviderOption{migrator.WithMigrationDirFormat(migrationfile.DirFormatAtlas)}, opts...)...)
	c.Assert(err, qt.IsNil)
	return mig.WithRevisionTableFormat(migrator.RevisionTableFormatAtlas).WithMigrationsTable("main", "")
}

// TestRecoveryRefusals_NameTheSchemaAndTableTheMigratorWasGiven covers the
// refusals that name a `ptah migrations` command over a migrator handed a
// schema or a table. Each command carries them, without which it reads the
// revision table where the default placement puts it and finds no row. A
// repair of a repeatable record over an Atlas directory also carries
// --dir-format atlas, which tells a row whose file is still in the directory
// from one no file carries.
func TestRecoveryRefusals_NameTheSchemaAndTableTheMigratorWasGiven(t *testing.T) {
	t.Run("a dirty repeatable record no file carries", func(t *testing.T) {
		c := qt.New(t)
		dbPath := filepath.Join(c.TempDir(), "app.db")
		failed := namedAtlasMigrator(c, dbPath, atlasRepeatableFiles(map[string]string{
			"R__user_names.sql": repeatableFailingUp,
		}), migrator.WithAtlasRepeatableMigrations())
		c.Assert(failed.MigrateUp(c.Context()), qt.ErrorAs, new(*migrator.RepeatableMigrationError))
		mig := namedAtlasMigrator(c, dbPath, atlasRepeatableFiles(map[string]string{"R__other.sql": repeatableAuditUp}),
			migrator.WithAtlasRepeatableMigrations())

		err := mig.MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{AllowDirty: true})

		c.Assert(err, qt.ErrorAs, new(*migrator.DirtyRepeatableError))
		c.Assert(err, qt.ErrorMatches, `(?s)repeatable migrations did not finish: user_names .*`+
			`with 'ptah migrations repair --repeatable user_names --dir-format atlas --revision-format atlas `+
			`--migrations-schema main'$`)
	})

	// The rollback reads no R__ file as repeatable, as ptah-compat migrate
	// down does not, and the repair it names still reads them that way, as
	// the run that wrote the row did.
	t.Run("a rollback over recorded repeatables", func(t *testing.T) {
		c := qt.New(t)
		dbPath := filepath.Join(c.TempDir(), "app.db")
		fsys := atlasRepeatableFiles(map[string]string{"R__user_names.sql": repeatableViewUp})
		applied := namedAtlasMigrator(c, dbPath, fsys, migrator.WithAtlasRepeatableMigrations())
		c.Assert(applied.MigrateUp(c.Context()), qt.IsNil)
		mig := namedAtlasMigrator(c, dbPath, fsys)

		err := mig.MigrateDownTo(clisurface.With(c.Context(), clisurface.Native), 0)

		c.Assert(err, qt.ErrorAs, new(*migrator.RepeatableRollbackError))
		c.Assert(err, qt.ErrorMatches, `(?s)cannot roll back: this database records repeatable migrations user_names, .*`+
			`'ptah migrations repair --repeatable <identity> --force --dir-format atlas --revision-format atlas `+
			`--migrations-schema main' and roll back again, or roll forward with a new migration instead$`)
		c.Assert(repeatableTableCount(c, dbPath, "users"), qt.Equals, 1)
	})

	t.Run("a resume over a changed file", func(t *testing.T) {
		c := qt.New(t)
		dbPath := filepath.Join(c.TempDir(), "restructured.db")
		_, failing := newDirtyRetryMigrator(
			c, dbPath, dirtyRetryFailingUp, migrator.MigrationTxModeNone, migrator.RevisionTableFormatPtah,
		)
		c.Assert(failing.WithMigrationsTable("main", "revisions").MigrateUp(c.Context()), qt.IsNotNil)
		conn, restructured := newDirtyRetryMigrator(c, dbPath, "CREATE TABLE audit (id INTEGER PRIMARY KEY);\n"+
			dirtyRetryFixedUp, migrator.MigrationTxModeNone, migrator.RevisionTableFormatPtah)

		err := restructured.WithMigrationsTable("main", "revisions").
			MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{AllowDirty: true})

		c.Assert(err, qt.ErrorMatches, `(?s).*migration 2 cannot resume automatically: .*then use `+
			`'ptah migrations repair --version 2 --force --migrations-schema main --migrations-table revisions'$`)
		c.Assert(dirtyRetryTableExists(c, conn, "audit"), qt.IsFalse)
	})
}

// TestWithRevisionTableFormat_DropsADefaultTableName names the Ptah default
// table and then selects the Atlas format, which replaces the name with its
// own default. The refusal names no --migrations-table, since the table it
// would name is not the one the migrator reads.
func TestWithRevisionTableFormat_DropsADefaultTableName(t *testing.T) {
	c := qt.New(t)
	dbPath := filepath.Join(c.TempDir(), "restructured.db")
	_, failing := newDirtyRetryMigrator(
		c, dbPath, dirtyRetryFailingUp, migrator.MigrationTxModeNone, migrator.RevisionTableFormatPtah,
	)
	named := failing.WithMigrationsTable("", "schema_migrations").WithRevisionTableFormat(migrator.RevisionTableFormatAtlas)
	c.Assert(named.MigrateUp(c.Context()), qt.IsNotNil)
	_, restructured := newDirtyRetryMigrator(c, dbPath, "CREATE TABLE audit (id INTEGER PRIMARY KEY);\n"+
		dirtyRetryFixedUp, migrator.MigrationTxModeNone, migrator.RevisionTableFormatPtah)

	err := restructured.WithMigrationsTable("", "schema_migrations").
		WithRevisionTableFormat(migrator.RevisionTableFormatAtlas).
		MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{AllowDirty: true})

	c.Assert(err, qt.ErrorMatches, `(?s).*migration 2 cannot resume automatically: .*then use `+
		`'ptah migrations repair --version 2 --force --revision-format atlas'$`)
}
