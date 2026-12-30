package atlasmigrate_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"ptah.run/internal/migrationwrite"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/internal/atlasreport"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

func defaultMigrateDiffFormat() migrationwrite.FileFormat {
	return migrationwrite.FileFormat{Template: atlasreport.NormalizeMigrateDiffFormat("")}
}

func concurrentIndexNode(name, table, column string) *ast.IndexNode {
	return &ast.IndexNode{
		Name:         name,
		Table:        table,
		Columns:      []string{column},
		Concurrently: true,
	}
}

func TestBuildMigrationFileContents_HappyPath(t *testing.T) {
	t.Run("transactional plan stays one plain file", func(t *testing.T) {
		c := qt.New(t)
		nodes := []ast.Node{
			ast.NewCreateTable("users").AddColumn(ast.NewColumn("id", "SERIAL").SetPrimary()),
		}

		contents, err := migrationwrite.BuildMigrationFileContents(
			t.Context(), selectedRuntime(c),
			platform.Postgres, capability.ForDialect(platform.Postgres), defaultMigrateDiffFormat(), nodes)

		c.Assert(err, qt.IsNil)
		c.Assert(contents, qt.HasLen, 1)
		c.Assert(contents[0].NameSuffix, qt.Equals, "")
		c.Assert(contents[0].NoTransaction, qt.IsFalse)
		c.Assert(contents[0].SQL, qt.Contains, `CREATE TABLE "users"`)
		c.Assert(contents[0].SQL, qt.Not(qt.Contains), "atlas:txmode")
	})

	t.Run("concurrent-only plan carries txmode none header", func(t *testing.T) {
		c := qt.New(t)
		nodes := []ast.Node{concurrentIndexNode("idx_users_email", "users", "email")}

		contents, err := migrationwrite.BuildMigrationFileContents(
			t.Context(), selectedRuntime(c),
			platform.Postgres, capability.ForDialect(platform.Postgres), defaultMigrateDiffFormat(), nodes)

		c.Assert(err, qt.IsNil)
		c.Assert(contents, qt.HasLen, 1)
		c.Assert(contents[0].NameSuffix, qt.Equals, "")
		c.Assert(contents[0].NoTransaction, qt.IsTrue)
		c.Assert(strings.HasPrefix(contents[0].SQL, "-- atlas:txmode none\n\n"), qt.IsTrue)
		c.Assert(contents[0].SQL, qt.Contains, "CREATE INDEX CONCURRENTLY")
	})

	t.Run("mixed plan splits into transactional then concurrent files", func(t *testing.T) {
		c := qt.New(t)
		nodes := []ast.Node{
			ast.NewCreateTable("orders").AddColumn(ast.NewColumn("id", "SERIAL").SetPrimary()),
			concurrentIndexNode("idx_users_email", "users", "email"),
		}

		contents, err := migrationwrite.BuildMigrationFileContents(
			t.Context(), selectedRuntime(c),
			platform.Postgres, capability.ForDialect(platform.Postgres), defaultMigrateDiffFormat(), nodes)

		c.Assert(err, qt.IsNil)
		c.Assert(contents, qt.HasLen, 2)
		c.Assert(contents[0].NameSuffix, qt.Equals, "_transactional")
		c.Assert(contents[0].NoTransaction, qt.IsFalse)
		c.Assert(contents[0].SQL, qt.Contains, `CREATE TABLE "orders"`)
		c.Assert(contents[0].SQL, qt.Not(qt.Contains), "atlas:txmode")
		c.Assert(contents[0].SQL, qt.Not(qt.Contains), "CONCURRENTLY")
		c.Assert(contents[1].NameSuffix, qt.Equals, "_concurrent_indexes")
		c.Assert(contents[1].NoTransaction, qt.IsTrue)
		c.Assert(strings.HasPrefix(contents[1].SQL, "-- atlas:txmode none\n\n"), qt.IsTrue)
		c.Assert(contents[1].SQL, qt.Contains, "CREATE INDEX CONCURRENTLY")
		c.Assert(contents[1].SQL, qt.Not(qt.Contains), "CREATE TABLE")
	})

	t.Run("comments accompany no-transaction statements in one file", func(t *testing.T) {
		c := qt.New(t)
		nodes := []ast.Node{
			ast.NewComment("concurrent index build"),
			concurrentIndexNode("idx_users_email", "users", "email"),
		}

		contents, err := migrationwrite.BuildMigrationFileContents(
			t.Context(), selectedRuntime(c),
			platform.Postgres, capability.ForDialect(platform.Postgres), defaultMigrateDiffFormat(), nodes)

		c.Assert(err, qt.IsNil)
		c.Assert(contents, qt.HasLen, 1)
		c.Assert(contents[0].NoTransaction, qt.IsTrue)
		c.Assert(strings.HasPrefix(contents[0].SQL, "-- atlas:txmode none\n\n"), qt.IsTrue)
		c.Assert(contents[0].SQL, qt.Contains, "concurrent index build")
		c.Assert(contents[0].SQL, qt.Contains, "CREATE INDEX CONCURRENTLY")
	})

	t.Run("non-postgres dialect never splits", func(t *testing.T) {
		c := qt.New(t)
		nodes := []ast.Node{
			ast.NewCreateTable("users").AddColumn(ast.NewColumn("id", "INTEGER").SetPrimary()),
			&ast.IndexNode{Name: "idx_users_email", Table: "users", Columns: []string{"email"}},
		}

		contents, err := migrationwrite.BuildMigrationFileContents(
			t.Context(), selectedRuntime(c),
			platform.MySQL, capability.ForDialect(platform.MySQL), defaultMigrateDiffFormat(), nodes)

		c.Assert(err, qt.IsNil)
		c.Assert(contents, qt.HasLen, 1)
		c.Assert(contents[0].NoTransaction, qt.IsFalse)
	})

	t.Run("deterministic output for identical plans", func(t *testing.T) {
		c := qt.New(t)
		buildNodes := func() []ast.Node {
			return []ast.Node{
				ast.NewCreateTable("orders").AddColumn(ast.NewColumn("id", "SERIAL").SetPrimary()),
				concurrentIndexNode("idx_users_email", "users", "email"),
			}
		}

		first, err := migrationwrite.BuildMigrationFileContents(
			t.Context(), selectedRuntime(c),
			platform.Postgres, capability.ForDialect(platform.Postgres), defaultMigrateDiffFormat(), buildNodes())
		c.Assert(err, qt.IsNil)
		second, err := migrationwrite.BuildMigrationFileContents(
			t.Context(), selectedRuntime(c),
			platform.Postgres, capability.ForDialect(platform.Postgres), defaultMigrateDiffFormat(), buildNodes())
		c.Assert(err, qt.IsNil)
		c.Assert(first, qt.DeepEquals, second)
	})
}

// TestBuildMigrationFileContents_LeadsWithTheEnumValueAddition covers
// stokaro/ptah#1714 on the compat path.
//
// A plan of this shape can produce NO files: an enum value addition beside a
// table change answered "cannot be split automatically". Both statements are
// ordinary and the order between them is not ambiguous -- PostgreSQL answers
// 55P04 to a statement that uses the value before the ADD VALUE has committed,
// so the enum file has to LEAD.
//
// The order is the assertion. Emitting the two the other way round still
// produces two files and still passes a count-only test, and would fail at
// apply for a plan the tool said it had written.
func TestBuildMigrationFileContents_LeadsWithTheEnumValueAddition(t *testing.T) {
	c := qt.New(t)
	nodes := []ast.Node{
		ast.NewCreateTable("orders").AddColumn(ast.NewColumn("id", "SERIAL").SetPrimary()),
		ast.NewAlterType("enum_status").AddOperation(ast.NewAddEnumValueOperation("archived")),
	}

	contents, err := migrationwrite.BuildMigrationFileContents(
		t.Context(), selectedRuntime(c),
		platform.Postgres, capability.ForDialect(platform.Postgres), defaultMigrateDiffFormat(), nodes)

	c.Assert(err, qt.IsNil)
	c.Assert(contents, qt.HasLen, 2)

	c.Assert(contents[0].NameSuffix, qt.Equals, "_enum_values")
	c.Assert(contents[0].SQL, qt.Contains, "ADD VALUE")
	c.Assert(contents[0].SQL, qt.Not(qt.Contains), "CREATE TABLE")

	c.Assert(contents[1].NameSuffix, qt.Equals, "_transactional")
	c.Assert(contents[1].SQL, qt.Contains, "CREATE TABLE")
	c.Assert(contents[1].SQL, qt.Not(qt.Contains), "ADD VALUE")
}

// TestBuildMigrationFileContents_TxModeRoundTrip proves the generated
// execution metadata survives parse -> render -> reload: files written with
// the Atlas txmode directive are reloaded by the migration provider with the
// matching no-transaction execution mode.
func TestBuildMigrationFileContents_TxModeRoundTrip(t *testing.T) {
	c := qt.New(t)
	nodes := []ast.Node{
		ast.NewCreateTable("orders").AddColumn(ast.NewColumn("id", "SERIAL").SetPrimary()),
		concurrentIndexNode("idx_users_email", "users", "email"),
	}
	contents, err := migrationwrite.BuildMigrationFileContents(
		t.Context(), selectedRuntime(c),
		platform.Postgres, capability.ForDialect(platform.Postgres), defaultMigrateDiffFormat(), nodes)
	c.Assert(err, qt.IsNil)
	c.Assert(contents, qt.HasLen, 2)

	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "1_add_transactional.sql"), []byte(contents[0].SQL), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "2_add_concurrent_indexes.sql"), []byte(contents[1].SQL), 0o600), qt.IsNil)

	provider, err := migrator.NewFSMigrationProvider(
		os.DirFS(dir),
		migrator.WithMigrationDirFormat(migrationfile.DirFormatAtlas),
	)
	c.Assert(err, qt.IsNil)
	migrations := provider.Migrations()
	c.Assert(migrations, qt.HasLen, 2)
	c.Assert(migrations[0].Version, qt.Equals, int64(1))
	c.Assert(migrations[0].UpTxMode, qt.Equals, migrationfile.FileTxModeUnspecified)
	c.Assert(migrations[1].Version, qt.Equals, int64(2))
	c.Assert(migrations[1].UpTxMode, qt.Equals, migrationfile.FileTxModeNone)
}

func validateAlter(table string, constraints ...string) *ast.AlterTableNode {
	operations := make([]ast.AlterOperation, 0, len(constraints))
	for _, name := range constraints {
		operations = append(operations, &ast.ValidateConstraintOperation{ConstraintName: name})
	}
	return &ast.AlterTableNode{Name: table, Operations: operations}
}

// TestBuildMigrationFileContents_ValidationFollowsInItsOwnFile covers a plan that
// validates constraints the database holds NOT VALID beside ordinary changes.
//
// The validations used to answer "has no ordered place", which left a project
// whose history ends with NOT VALID keys unable to generate anything else. They
// scan under a weaker lock only when they commit apart from the other
// statements, so they follow in a file of their own. The order is the
// assertion: the validations come last, whatever the plan listed.
func TestBuildMigrationFileContents_ValidationFollowsInItsOwnFile(t *testing.T) {
	c := qt.New(t)
	nodes := []ast.Node{
		validateAlter("ledger", "fk_a", "fk_b"),
		ast.NewCreateTable("orders").AddColumn(ast.NewColumn("id", "SERIAL").SetPrimary()),
		concurrentIndexNode("idx_users_email", "users", "email"),
	}

	contents, err := migrationwrite.BuildMigrationFileContents(
		t.Context(), selectedRuntime(c),
		platform.Postgres, capability.ForDialect(platform.Postgres), defaultMigrateDiffFormat(), nodes)

	c.Assert(err, qt.IsNil)
	c.Assert(contents, qt.HasLen, 3)
	c.Assert(contents[0].NameSuffix, qt.Equals, "_transactional")
	c.Assert(contents[0].SQL, qt.Not(qt.Contains), "VALIDATE CONSTRAINT")
	c.Assert(contents[1].NameSuffix, qt.Equals, "_concurrent_indexes")
	c.Assert(contents[2].NameSuffix, qt.Equals, "_constraint_validations")
	c.Assert(contents[2].NoTransaction, qt.IsTrue)
	c.Assert(strings.HasPrefix(contents[2].SQL, "-- atlas:txmode none\n\n"), qt.IsTrue)
	c.Assert(contents[2].SQL, qt.Contains, `VALIDATE CONSTRAINT "fk_a"`)
	c.Assert(contents[2].SQL, qt.Contains, `VALIDATE CONSTRAINT "fk_b"`)
	c.Assert(contents[2].SQL, qt.Not(qt.Contains), "CREATE")
}

// TestBuildMigrationFileContents_RefusesAValidationBesideItsAddition keeps the
// pair together: an ALTER that adds a constraint NOT VALID and validates it in
// the same statement list is one migration of its own, and splitting it would
// separate the two.
func TestBuildMigrationFileContents_RefusesAValidationBesideItsAddition(t *testing.T) {
	c := qt.New(t)
	pair := &ast.AlterTableNode{Name: "ledger", Operations: []ast.AlterOperation{
		&ast.AddConstraintOperation{Constraint: &ast.ConstraintNode{Name: "fk_a", Type: ast.ForeignKeyConstraint, NotValid: true}},
		&ast.ValidateConstraintOperation{ConstraintName: "fk_a"},
	}}
	nodes := []ast.Node{
		ast.NewCreateTable("orders").AddColumn(ast.NewColumn("id", "SERIAL").SetPrimary()),
		pair,
	}

	_, err := migrationwrite.BuildMigrationFileContents(
		t.Context(), selectedRuntime(c),
		platform.Postgres, capability.ForDialect(platform.Postgres), defaultMigrateDiffFormat(), nodes)

	c.Assert(err, qt.ErrorMatches, `.*generated migration mixes transactional statements with ALTER TABLE ledger.*`)
}
