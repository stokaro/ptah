package migrator_test

import (
	"errors"
	"strings"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

// renamingRewriter is a [migrator.StatementRewriter] that sends every
// statement creating table a as one creating table rewritten_a, and records
// each statement it is asked to rewrite. It refuses the statements that
// contain refuse, when refuse is set. The refusal of a revision table with a
// named engine needs an engine with an engine clause, and is driven against
// ClickHouse under integration/.
type renamingRewriter struct {
	asked  []string
	refuse string
}

var errRewriterRefusal = errors.New("refused by the rewriter")

func (r *renamingRewriter) ValidateStatement(statement string) error {
	if r.refuse != "" && strings.Contains(statement, r.refuse) {
		return errRewriterRefusal
	}
	return nil
}

func (r *renamingRewriter) RewriteStatement(statement string) string {
	r.asked = append(r.asked, statement)
	return strings.Replace(statement, "CREATE TABLE a ", "CREATE TABLE rewritten_a ", 1)
}

// rewrittenHistory creates table a at version 1.
var rewrittenHistory = fstest.MapFS{
	"0000000001_a.up.sql":   {Data: []byte("CREATE TABLE a (id INTEGER PRIMARY KEY);\n")},
	"0000000001_a.down.sql": {Data: []byte("DROP TABLE a;\n")},
}

// A rewriter installed on the migrator decides the statement a run sends: the
// history's CREATE TABLE a arrives as CREATE TABLE rewritten_a, and the
// version is recorded as applied.
func TestMigratorWithStatementRewriter_HappyPath(t *testing.T) {
	c := qt.New(t)
	conn := sqliteConnection(c, "rewritten.db")
	mig, err := migrator.NewFSMigrator(conn, rewrittenHistory, migrator.WithMigrationDirFormat(migrationfile.DirFormatPtah))
	c.Assert(err, qt.IsNil)

	err = mig.WithStatementValidator(&renamingRewriter{}).MigrateUp(c.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(sqliteTableNames(c, conn), qt.Contains, "rewritten_a")
	c.Assert(sqliteTableNames(c, conn), qt.Not(qt.Contains), "a")
	status, err := mig.GetMigrationStatus(c.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(status.CurrentVersion, qt.Equals, int64(1))
}

// The provider option reaches the rewrite as the migrator's own does.
func TestFSProviderWithStatementRewriter_HappyPath(t *testing.T) {
	c := qt.New(t)
	conn := sqliteConnection(c, "provider.db")
	mig, err := migrator.NewFSMigrator(conn, rewrittenHistory,
		migrator.WithMigrationDirFormat(migrationfile.DirFormatPtah),
		migrator.WithStatementValidator(&renamingRewriter{}),
	)
	c.Assert(err, qt.IsNil)

	err = mig.MigrateUp(c.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(sqliteTableNames(c, conn), qt.Contains, "rewritten_a")
	c.Assert(sqliteTableNames(c, conn), qt.Not(qt.Contains), "a")
}

// The revision table's own CREATE is asked of the rewriter, so a confinement
// that holds only for the rewritten statement holds for Ptah's bookkeeping
// too.
func TestMigratorWithStatementRewriter_HappyPathRewritesRevisionTable(t *testing.T) {
	c := qt.New(t)
	conn := sqliteConnection(c, "revisions.db")
	mig, err := migrator.NewFSMigrator(conn, rewrittenHistory, migrator.WithMigrationDirFormat(migrationfile.DirFormatPtah))
	c.Assert(err, qt.IsNil)
	rewriter := &renamingRewriter{}

	err = mig.WithStatementValidator(rewriter).MigrateUp(c.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(strings.Join(rewriter.asked, "\n"), qt.Matches, `(?s).*CREATE TABLE IF NOT EXISTS "?schema_migrations"? .*`)
}

// Without a named engine the revision table's CREATE is Ptah's own and is not
// put before the validator, which may refuse a spelling it never had to read.
func TestMigratorWithStatementValidator_HappyPathRevisionTableWithoutEngine(t *testing.T) {
	c := qt.New(t)
	conn := sqliteConnection(c, "default-engine.db")
	mig, err := migrator.NewFSMigrator(conn, rewrittenHistory, migrator.WithMigrationDirFormat(migrationfile.DirFormatPtah))
	c.Assert(err, qt.IsNil)

	err = mig.WithStatementValidator(&renamingRewriter{refuse: "schema_migrations"}).MigrateUp(c.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(sqliteTableNames(c, conn), qt.Contains, "schema_migrations")
}
