//go:build integration

package providercli_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	// The test writes the tables the provider reads, and reads back what an
	// apply left, through a driver of its own, so neither passes through the
	// provider the command used.
	_ "modernc.org/sqlite"

	"ptah.run/internal/testutils"
)

// constraintsFixture is the CLI over a fixture database the test wrote with
// statements, served by the provider that reads, compares and plans the
// foreign keys, CHECKs and index NULLS orders of its tables. mode selects the
// provider's features.
func constraintsFixture(c *qt.C, mode string, statements ...string) providerCLI {
	c.Helper()
	spec := fixtureReleaseSpec(c, "constraints", testutils.FixtureRelease{})
	spec.Environment = append(spec.Environment, "FIXTURE_CONSTRAINT_MODE="+mode)
	f := newProviderCLI(c, spec)
	writeSQLite(c, f.databasePath, statements...)
	return f
}

// writeSQLite runs statements on the database file at path.
func writeSQLite(c *qt.C, path string, statements ...string) {
	c.Helper()
	db, err := sql.Open("sqlite", path)
	c.Assert(err, qt.IsNil)
	defer func() { c.Assert(db.Close(), qt.IsNil) }()
	for _, statement := range statements {
		_, err := db.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
}

// declare writes the desired schema the next command reads.
func (f providerCLI) declare(c *qt.C, schema string) {
	c.Helper()
	c.Assert(os.WriteFile(f.schemaPath, []byte(schema), 0o600), qt.IsNil)
}

// storedTable is the statement SQLite keeps for a table, or for an index.
func (f providerCLI) storedTable(c *qt.C, name string) string {
	c.Helper()
	db, err := sql.Open("sqlite", f.databasePath)
	c.Assert(err, qt.IsNil)
	defer func() { c.Assert(db.Close(), qt.IsNil) }()
	var statement string
	c.Assert(db.QueryRowContext(c.Context(), `SELECT sql FROM sqlite_schema WHERE name = ?`, name).Scan(&statement), qt.IsNil)
	return statement
}

// foreignKeys are the foreign keys SQLite enforces on a table, each as
// "<column> -> <table>(<column>) ON DELETE <rule>".
func (f providerCLI) foreignKeys(c *qt.C, table string) []string {
	c.Helper()
	return sqliteStrings(c, f.databasePath, `SELECT "from" || ' -> ' || "table" || '(' || "to" || ') ON DELETE ' || on_delete FROM pragma_foreign_key_list(?) ORDER BY id`, table)
}

// insert runs one INSERT on a connection that enforces foreign keys and
// returns its error.
func (f providerCLI) insert(c *qt.C, statement string) error {
	c.Helper()
	db, err := sql.Open("sqlite", f.databasePath+"?_pragma=foreign_keys(1)")
	c.Assert(err, qt.IsNil)
	defer func() { c.Assert(db.Close(), qt.IsNil) }()
	_, err = db.ExecContext(c.Context(), statement)
	return err
}

const (
	// heldScoreCheck is a table whose CHECK SQLite keeps as written, with the
	// number as a string literal.
	heldScoreCheck = `CREATE TABLE "items" ("id" INTEGER NOT NULL PRIMARY KEY, "score" INTEGER NOT NULL, CONSTRAINT "items_score_check" CHECK (score >= '0'))`
	// heldOwnersAndPosts are two tables with no foreign key between them.
	heldOwners = `CREATE TABLE "owners" ("id" INTEGER NOT NULL PRIMARY KEY)`
	heldPosts  = `CREATE TABLE "posts" ("id" INTEGER NOT NULL PRIMARY KEY, "owner_id" INTEGER NOT NULL)`
)

// declaredScoreCheck declares items with the CHECK expression check under
// the name the table holds.
func declaredScoreCheck(check string) string {
	return "tables:\n  items:\n    columns:\n      id: {type: INTEGER, primary: true, not_null: true}\n" +
		"      score: {type: INTEGER, not_null: true, check: \"" + check + "\", check_name: items_score_check}\n"
}

// declaredPosts declares owners and posts, with owner as the YAML of
// posts.owner_id.
func declaredPosts(owner string) string {
	return "tables:\n  owners:\n    columns:\n      id: {type: INTEGER, primary: true, not_null: true}\n" +
		"  posts:\n    columns:\n      id: {type: INTEGER, primary: true, not_null: true}\n      owner_id: " + owner + "\n"
}

const (
	// referencingOwner is posts.owner_id referencing owners.id through
	// posts_owner_fk.
	referencingOwner = `{type: INTEGER, not_null: true, foreign: "owners(id)", foreign_key_name: posts_owner_fk, on_delete: CASCADE}`
	// plainOwner is posts.owner_id with no reference.
	plainOwner = `{type: INTEGER, not_null: true}`
)

// A CHECK the database keeps in a spelling of its own, `score >= '0'`, is the
// declared `score >= 0` by the provider's reading, and the plan leaves it.
// Compared by its text, it would be dropped and added on every run.
func TestProviderCheckEquivalence_HappyPath(t *testing.T) {
	c := qt.New(t)
	f := constraintsFixture(c, "", heldScoreCheck)
	f.declare(c, declaredScoreCheck("score >= 0"))

	planned := f.plan(c)

	c.Assert(planned, qt.Contains, `"outcome": "no-changes"`)
	c.Assert(f.storedTable(c, "items"), qt.Equals, heldScoreCheck)
}

// A CHECK the provider reads as another constraint is replaced: the plan
// hands the table to the provider, which rebuilds it, the database then
// refuses a row the new CHECK forbids, and a second plan leaves the table.
func TestProviderCheckChange_HappyPath(t *testing.T) {
	c := qt.New(t)
	f := constraintsFixture(c, "", heldScoreCheck)
	c.Assert(f.insert(c, `INSERT INTO "items" ("id", "score") VALUES (1, 0)`), qt.IsNil)
	f.declare(c, declaredScoreCheck("score >= 0 AND score < 10"))

	c.Assert(f.plan(c), qt.Contains, `"outcome": "changes"`)
	f.success(c, "apply", "--plan", f.planPath, "--tx-mode", "none", "--auto-approve")

	c.Assert(f.storedTable(c, "items"), qt.Equals,
		`CREATE TABLE "items" ("id" INTEGER NOT NULL PRIMARY KEY, "score" INTEGER NOT NULL, CONSTRAINT "items_score_check" CHECK (score >= 0 AND score < 10))`)
	c.Assert(f.insert(c, `INSERT INTO "items" ("id", "score") VALUES (2, 10)`), qt.ErrorMatches, `.*CHECK constraint failed.*`)
	c.Assert(f.insert(c, `INSERT INTO "items" ("id", "score") VALUES (3, 9)`), qt.IsNil)
	c.Assert(f.plan(c), qt.Contains, `"outcome": "no-changes"`)
}

// A foreign key declared on a column of a kept table is added by the
// provider, the database enforces it, and the read reports it, so a second
// plan leaves it; declared away, it is dropped.
func TestProviderForeignKeyChanges_HappyPath(t *testing.T) {
	c := qt.New(t)
	f := constraintsFixture(c, "", heldOwners, heldPosts)
	f.declare(c, declaredPosts(referencingOwner))

	c.Assert(f.plan(c), qt.Contains, `"outcome": "changes"`)
	f.success(c, "apply", "--plan", f.planPath, "--tx-mode", "none", "--auto-approve")

	c.Assert(f.foreignKeys(c, "posts"), qt.DeepEquals, []string{"owner_id -> owners(id) ON DELETE CASCADE"})
	c.Assert(f.insert(c, `INSERT INTO "posts" ("id", "owner_id") VALUES (1, 7)`), qt.ErrorMatches, `.*FOREIGN KEY constraint failed.*`)
	read := f.success(c, "inspect", "--format", "json")
	c.Assert(read, qt.Contains, `"posts_owner_fk"`)
	c.Assert(f.plan(c), qt.Contains, `"outcome": "no-changes"`)

	f.declare(c, declaredPosts(plainOwner))
	c.Assert(f.plan(c), qt.Contains, `"outcome": "changes"`)
	f.success(c, "apply", "--plan", f.planPath, "--tx-mode", "none", "--auto-approve")
	c.Assert(f.foreignKeys(c, "posts"), qt.IsNil)
	c.Assert(f.plan(c), qt.Contains, `"outcome": "no-changes"`)
}

// A provider that reads constraints and does not plan their change has the
// change of a kept table's constraint refused by the table, and the database
// keeps what it held.
func TestProviderConstraintChangesWithoutThePlanner_FailurePath(t *testing.T) {
	c := qt.New(t)
	f := constraintsFixture(c, "unplanned", heldOwners, heldPosts)
	f.declare(c, declaredPosts(referencingOwner))

	_, diagnostics, code := f.run(c, c.Context(), "plan", "--schema-file", f.schemaPath, "--output", f.planPath, "--format=json")

	c.Assert(code, qt.Equals, 2)
	c.Assert(diagnostics, qt.Matches, `(?s).*changing constraint posts_owner_fk of table (main\.)?posts on the fixture engine, whose provider does not plan it.*`)
	c.Assert(f.foreignKeys(c, "posts"), qt.IsNil)
}

// declaredScoreIndex declares items with an index on score whose key states
// nulls, an HCL index key attribute.
func declaredScoreIndex(nulls string) string {
	return `schema "main" {}
table "items" {
  schema = schema.main
  column "id" {
    type = INTEGER
    null = false
  }
  column "score" {
    type = INTEGER
    null = false
  }
  primary_key {
    columns = [column.id]
  }
  index "items_by_score" {
    on {
      column = column.score
      ` + nulls + `
    }
  }
}
`
}

// heldScoreIndex is items with an ascending index on score, whose NULLS
// SQLite sorts first.
var heldScoreIndex = []string{`CREATE TABLE "items" ("id" INTEGER NOT NULL PRIMARY KEY, "score" INTEGER NOT NULL)`,
	`CREATE INDEX "items_by_score" ON "items" ("score")`}

// scoreIndexFixture is the CLI over heldScoreIndex, with the HCL document
// declaring items' index key with nulls.
func scoreIndexFixture(c *qt.C, nulls string) providerCLI {
	c.Helper()
	f := constraintsFixture(c, "", heldScoreIndex...)
	f.schemaPath = filepath.Join(filepath.Dir(f.schemaPath), "schema.hcl")
	f.declare(c, declaredScoreIndex(nulls))
	return f
}

// An index key declared NULLS FIRST is the ascending key SQLite holds, whose
// NULLS it sorts first, and the plan leaves the index.
func TestProviderIndexNullsOrder_HappyPath(t *testing.T) {
	c := qt.New(t)
	f := scoreIndexFixture(c, "nulls_first = true")

	planned := f.plan(c)

	c.Assert(planned, qt.Contains, `"outcome": "no-changes"`)
}

// An index key declared NULLS LAST is another key than the one SQLite holds.
// The provider is handed the index and refuses it in its words, since SQLite
// cannot build it, and the index stays. Without the order compared, the plan
// would report the index synced.
func TestProviderIndexNullsOrder_FailurePath(t *testing.T) {
	c := qt.New(t)
	f := scoreIndexFixture(c, "nulls_last = true")

	_, diagnostics, code := f.run(c, c.Context(), "plan", "--schema-file", f.schemaPath, "--output", f.planPath, "--format=json")

	c.Assert(code, qt.Equals, 2)
	c.Assert(diagnostics, qt.Contains, `SQLite keeps no NULLS order in an index key, so the fixture cannot build index items_by_score with NULLS LAST`)
	c.Assert(f.storedTable(c, "items_by_score"), qt.Equals, heldScoreIndex[1])
}

// `migrations generate` of two tables, one referencing the other through a
// table constraint, writes their creation to the up file and their removal to
// the down file. The down file's plan drops the tables the up file creates,
// starting from each table as the host projects it from its declaration and
// the foreign key the up file adds, in the form a provider read reports.
// Without that projection the command has no capture of the referencing
// table and refuses to plan the down file.
func TestProviderForeignKeyMigration_HappyPath(t *testing.T) {
	c := qt.New(t)
	f := constraintsFixture(c, "text")
	f.declare(c, declaredPosts(plainOwner)+"constraints:\n  posts_owner_fk:\n    table: posts\n    type: FOREIGN KEY\n    columns: [owner_id]\n"+
		"    foreign_table: owners\n    foreign_column: id\n    on_delete: CASCADE\n")

	_, diagnostics, code, dir := f.generateMigration(c)

	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", diagnostics))
	c.Assert(upMigration(c, dir), qt.Contains,
		`CREATE TABLE "posts" ("id" INTEGER NOT NULL PRIMARY KEY, "owner_id" INTEGER NOT NULL, CONSTRAINT "posts_owner_fk" FOREIGN KEY ("owner_id") REFERENCES "owners" ("id") ON DELETE CASCADE);`)
	down := downMigration(c, dir)
	c.Assert(down, qt.Contains, `DROP TABLE "posts";`)
	c.Assert(down, qt.Contains, `DROP TABLE "owners";`)
}

// A column added with a constraint of its own, a CHECK or a foreign key, is
// dropped again by the down file of the migration that adds it, and the table
// is back to what it held. The provider plans that down file from the table
// the host projects the up file to leave, and decides by its constraints: it
// rebuilds a table whose constraints change and drops a column in place
// otherwise. Without the column's constraint in the projection the table's
// constraints look unchanged, the down file drops the column in place, and
// SQLite refuses to drop a column a constraint of the table still names.
func TestProviderAddedColumnConstraintMigration_HappyPath(t *testing.T) {
	const (
		bareItems = `CREATE TABLE "items" ("id" INTEGER NOT NULL PRIMARY KEY)`
		barePosts = `CREATE TABLE "posts" ("id" INTEGER NOT NULL PRIMARY KEY)`
		items     = "tables:\n  items:\n    columns:\n      id: {type: INTEGER, primary: true, not_null: true}\n      score: "
	)
	tests := []struct {
		name   string
		held   []string
		schema string
		table  string
		wantUp string
	}{
		{name: "named CHECK", held: []string{bareItems}, schema: items + `{type: INTEGER, check: "score >= 0", check_name: items_score_check}` + "\n", table: "items",
			wantUp: `CREATE TABLE "items" ("id" INTEGER NOT NULL PRIMARY KEY, "score" INTEGER, CONSTRAINT "items_score_check" CHECK (score >= 0))`},
		{name: "CHECK named by the host", held: []string{bareItems}, schema: items + `{type: INTEGER, check: "score >= 0"}` + "\n", table: "items",
			wantUp: `CREATE TABLE "items" ("id" INTEGER NOT NULL PRIMARY KEY, "score" INTEGER, CONSTRAINT "items_score_check" CHECK (score >= 0))`},
		{name: "foreign key", held: []string{heldOwners, barePosts}, schema: declaredPosts(`{type: INTEGER, foreign: "owners(id)", foreign_key_name: posts_owner_fk}`), table: "posts",
			wantUp: `CREATE TABLE "posts" ("id" INTEGER NOT NULL PRIMARY KEY, "owner_id" INTEGER, CONSTRAINT "posts_owner_fk" FOREIGN KEY ("owner_id") REFERENCES "owners" ("id"))`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			f := constraintsFixture(c, "migrations", test.held...)
			f.declare(c, test.schema)
			_, diagnostics, code, dir := f.generateMigration(c)
			c.Assert(code, qt.Equals, 0, qt.Commentf("%s", diagnostics))

			// The fixture rebuilds a table to change its constraints, and a
			// rebuild drops the table it replaces.
			runProviderMigration(c, f, "up", "--migrations-dir", dir, "--allow-destructive")
			c.Assert(f.storedTable(c, test.table), qt.Equals, test.wantUp)
			runProviderMigration(c, f, "down", "--migrations-dir", dir, "--target", "0", "--confirm")

			c.Assert(f.storedTable(c, test.table), qt.Equals, test.held[len(test.held)-1])
		})
	}
}

// downMigration returns the text of the one down migration in dir.
func downMigration(c *qt.C, dir string) string {
	c.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "*.down.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.HasLen, 1)
	data, err := os.ReadFile(files[0])
	c.Assert(err, qt.IsNil)
	return string(data)
}

const (
	// heldAccounts is a table another table references. It sorts before the
	// table that references it, which is the order a comparison lists
	// removals in.
	heldAccounts = `CREATE TABLE "accounts" ("id" INTEGER NOT NULL PRIMARY KEY)`
	// heldOrders references accounts through a foreign key the read reports.
	heldOrders = `CREATE TABLE "orders" ("id" INTEGER NOT NULL PRIMARY KEY, "account_id" INTEGER NOT NULL, ` +
		`CONSTRAINT "orders_account_fk" FOREIGN KEY ("account_id") REFERENCES "accounts" ("id"))`
	// heldKept is a table the declaration keeps.
	heldKept = `CREATE TABLE "kept" ("id" INTEGER NOT NULL PRIMARY KEY)`
	// declaredKept declares kept alone, so a plan removes accounts and orders.
	declaredKept = "tables:\n  kept:\n    columns:\n      id: {type: INTEGER, primary: true, not_null: true}\n"
)

// referencedRemovalFixture is the CLI over accounts, orders and kept, with a
// row in orders that references a row in accounts, served by a provider whose
// sessions enforce foreign keys. mode selects the provider's features.
func referencedRemovalFixture(c *qt.C, mode string) providerCLI {
	c.Helper()
	spec := fixtureReleaseSpec(c, "constraints", testutils.FixtureRelease{})
	spec.Environment = append(spec.Environment, "FIXTURE_CONSTRAINT_MODE="+mode, "FIXTURE_FOREIGN_KEYS=on")
	f := newProviderCLI(c, spec)
	db, err := sql.Open("sqlite", f.databasePath)
	c.Assert(err, qt.IsNil)
	defer func() { c.Assert(db.Close(), qt.IsNil) }()
	for _, statement := range []string{heldAccounts, heldOrders, heldKept, `INSERT INTO "accounts" ("id") VALUES (1)`,
		`INSERT INTO "orders" ("id", "account_id") VALUES (1, 1)`} {
		_, err := db.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	return f
}

// Two removed tables, one referencing the other through a foreign key the
// read reports, are dropped referencing table first when the provider drops
// each table in its own step, in place of the host's. The host chains those
// steps in its removal order. In the order the comparison lists the removals,
// accounts goes first, and SQLite refuses that drop while orders still
// references its row, so the apply fails and both tables stay.
func TestProviderRemovesAReferencedTableAfterItsReferences_HappyPath(t *testing.T) {
	c := qt.New(t)
	f := referencedRemovalFixture(c, "text")
	f.declare(c, declaredKept)

	c.Assert(f.plan(c), qt.Contains, `"outcome": "changes"`)
	f.success(c, "apply", "--plan", f.planPath, "--tx-mode", "none", "--auto-approve")

	c.Assert(f.tableNames(c), qt.DeepEquals, []string{"kept"})
	c.Assert(f.plan(c), qt.Contains, `"outcome": "no-changes"`)
}

func TestProviderSQLitePrefix_HappyPath(t *testing.T) {
	c := qt.New(t)
	f := constraintsFixture(c, "", `CREATE TABLE "sqlitedata" ("id" INTEGER NOT NULL PRIMARY KEY)`)
	f.declare(c, "tables:\n  sqlitedata:\n    columns:\n      id: {type: INTEGER, primary: true, not_null: true}\n")
	c.Assert(f.plan(c), qt.Contains, `"outcome": "no-changes"`)
}

func TestProviderConstraintRebuildKeepsPartialIndex(t *testing.T) {
	c := qt.New(t)
	f := constraintsFixture(c, "", heldScoreCheck, heldPositiveScores[1])
	f.declare(c, declaredScoreCheck("score >= 1")+"    indexes:\n      items_positive: {fields: [score], where: \"score > 0\"}\n")
	c.Assert(f.plan(c), qt.Contains, `"outcome": "changes"`)
	f.success(c, "apply", "--plan", f.planPath, "--tx-mode", "none", "--auto-approve")
	c.Assert(f.storedTable(c, "items_positive"), qt.Equals, heldPositiveScores[1])
	c.Assert(f.plan(c), qt.Contains, `"outcome": "no-changes"`)
}

func TestProviderConstraintAndColumnChange(t *testing.T) {
	for _, test := range []struct {
		name, table, schema, want string
		statements                []string
	}{
		{"foreign key", "posts", declaredPosts(`{type: INTEGER, not_null: true, foreign: "owners(id)", foreign_key_name: posts_owner_fk, on_delete: RESTRICT}`) + "      added: {type: INTEGER}\n", "ON DELETE RESTRICT", []string{heldOwners, `CREATE TABLE "posts" ("id" INTEGER NOT NULL PRIMARY KEY, "owner_id" INTEGER NOT NULL, CONSTRAINT "posts_owner_fk" FOREIGN KEY ("owner_id") REFERENCES "owners" ("id") ON DELETE CASCADE)`}},
		{"unique", "pairs", declaredPairs("      added: {type: INTEGER}\nconstraints:\n  pairs_a_b_key:\n    table: pairs\n    type: UNIQUE\n    columns: [a]\n"), `UNIQUE ("a")`, []string{heldPairs}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			f := constraintsFixture(c, "", test.statements...)
			f.declare(c, test.schema)
			c.Assert(f.plan(c), qt.Contains, `"outcome": "changes"`)
			f.success(c, "apply", "--plan", f.planPath, "--tx-mode", "none", "--auto-approve")
			c.Assert(f.storedTable(c, test.table), qt.Contains, test.want)
			c.Assert(f.plan(c), qt.Contains, `"outcome": "no-changes"`)
		})
	}
}

func TestProviderConstraintUnsupported_FailurePath(t *testing.T) {
	for _, test := range []struct{ name, held, schema string }{
		{"unnamed check", `CREATE TABLE "items" ("id" INTEGER NOT NULL PRIMARY KEY, "score" INTEGER NOT NULL, CHECK (score > 0))`, "tables:\n  items:\n    columns:\n      id: {type: INTEGER, primary: true, not_null: true}\n      score: {type: INTEGER, not_null: true}\n"},
		{"new default", heldScoreCheck, declaredScoreCheck("score >= 0") + "      n: {type: INTEGER, default: 5}\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			f := constraintsFixture(c, "", test.held)
			f.declare(c, test.schema)
			_, diagnostics, code := f.run(c, c.Context(), "plan", "--schema-file", f.schemaPath, "--output", f.planPath, "--format=json")
			c.Assert(code, qt.Not(qt.Equals), 0, qt.Commentf("%s", diagnostics))
			c.Assert(f.storedTable(c, "items"), qt.Equals, test.held)
		})
	}
}

func TestProviderConstraintAndIndexChange_FailurePath(t *testing.T) {
	c := qt.New(t)
	f := constraintsFixture(c, "", heldOwners, `CREATE TABLE "posts" ("id" INTEGER NOT NULL PRIMARY KEY, "owner_id" INTEGER NOT NULL, CONSTRAINT "posts_owner_fk" FOREIGN KEY ("owner_id") REFERENCES "owners" ("id") ON DELETE CASCADE)`)
	f.declare(c, declaredPosts(strings.Replace(referencingOwner, "CASCADE", "RESTRICT", 1))+"    indexes:\n      post_owners: {fields: [owner_id]}\n")
	_, diagnostics, code := f.run(c, c.Context(), "plan", "--schema-file", f.schemaPath, "--output", f.planPath, "--format=json")
	c.Assert(code, qt.Not(qt.Equals), 0, qt.Commentf("%s", diagnostics))
	c.Assert(diagnostics, qt.Contains, "constraint posts_owner_fk")
}

// keyedFixture is the CLI over heldRegions, served by the constraints fixture
// that reads primary keys in key order, and plans their change where mode is
// planned.
func keyedFixture(c *qt.C, mode string) providerCLI {
	c.Helper()
	f := newProviderCLI(c, fixtureSpec(c, "constraints", "FIXTURE_PRIMARY_KEYS="+mode))
	writeSQLite(c, f.databasePath, heldRegions, `INSERT INTO "regions" ("id", "code", "name") VALUES (1, 'CZ', 'Czechia'), (2, 'NO', 'Norway')`)
	return f
}

// heldRegions is a table whose key is its first column.
const heldRegions = `CREATE TABLE "regions" ("id" INTEGER NOT NULL PRIMARY KEY, "code" TEXT NOT NULL, "name" TEXT NOT NULL)`

// declaredRegions declares regions with key as its primary key.
func declaredRegions(key string) string {
	return "tables:\n  regions:\n    primary_key: " + key + "\n    columns:\n      id: {type: INTEGER, not_null: true}\n" +
		"      code: {type: TEXT, not_null: true}\n      name: {type: TEXT, not_null: true}\n"
}

// primaryKey reads the members of a table's key from the database file, in key
// order.
func (f providerCLI) primaryKey(c *qt.C, table string) []string {
	c.Helper()
	return sqliteStrings(c, f.databasePath, `SELECT name FROM pragma_table_info(?) WHERE pk > 0 ORDER BY pk`, table)
}

// A declared key that differs from the held one, in its members and then in
// their order alone, is planned and applied by the provider, and read back
// from the database. The rows stay, and a second plan finds nothing to change.
func TestProviderPrimaryKeyChange_HappyPath(t *testing.T) {
	c := qt.New(t)
	f := keyedFixture(c, "planned")
	c.Assert(f.primaryKey(c, "regions"), qt.DeepEquals, []string{"id"})

	for _, key := range [][]string{{"id", "code"}, {"code", "id"}} {
		f.declare(c, declaredRegions("["+strings.Join(key, ", ")+"]"))
		c.Assert(f.plan(c), qt.Contains, `"outcome": "changes"`)
		f.success(c, "apply", "--plan", f.planPath, "--tx-mode", "none", "--auto-approve")

		c.Assert(f.primaryKey(c, "regions"), qt.DeepEquals, key)
		c.Assert(sqliteStrings(c, f.databasePath, `SELECT name FROM regions WHERE ? = '' ORDER BY id`, ""), qt.DeepEquals, []string{"Czechia", "Norway"})
		c.Assert(f.plan(c), qt.Contains, `"outcome": "no-changes"`)
	}
}

// A provider that reads keys and does not plan their change has the change
// refused by the table, and the database keeps the key it held.
func TestProviderPrimaryKeyChange_FailurePath(t *testing.T) {
	c := qt.New(t)
	f := keyedFixture(c, "observed")
	f.declare(c, declaredRegions("[code, id]"))

	_, diagnostics, code := f.run(c, c.Context(), "plan", "--schema-file", f.schemaPath, "--output", f.planPath, "--format=json")

	c.Assert(code, qt.Equals, 2)
	c.Assert(diagnostics, qt.Matches, `(?s).*changing the primary key of table (main\.)?regions on the fixture engine, whose provider does not plan it.*`)
	c.Assert(f.primaryKey(c, "regions"), qt.DeepEquals, []string{"id"})
}

// declaredScoreStorage declares items with an index on score whose storage
// parameter pages_per_range has value.
func declaredScoreStorage(value string) string {
	return strings.Replace(declaredScoreIndex(""), "  }\n}\n", "    page_per_range = \""+value+"\"\n  }\n}\n", 1)
}

// The provider spells the storage parameters of a declared index as its read
// spells the held ones, so another spelling of one setting plans nothing, and
// another value rebuilds the index.
func TestProviderIndexStorageParameters_HappyPath(t *testing.T) {
	c := qt.New(t)
	f := newProviderCLI(c, fixtureSpec(c, "constraints", "FIXTURE_INDEX_STORAGE=true"))
	writeSQLite(c, f.databasePath, heldScoreIndex[0], `CREATE INDEX "items_by_score" ON "items" ("score") /* storage pages_per_range=70 */`)
	f.schemaPath = filepath.Join(filepath.Dir(f.schemaPath), "schema.hcl")
	f.declare(c, declaredScoreStorage("070"))
	c.Assert(f.plan(c), qt.Contains, `"outcome": "no-changes"`)

	f.declare(c, declaredScoreStorage("80"))
	c.Assert(f.plan(c), qt.Contains, `"outcome": "changes"`)
	f.success(c, "apply", "--plan", f.planPath, "--tx-mode", "none", "--auto-approve")

	c.Assert(f.storedTable(c, "items_by_score"), qt.Equals, `CREATE INDEX "items_by_score" ON "items" ("score") /* storage pages_per_range=80 */`)
	c.Assert(f.plan(c), qt.Contains, `"outcome": "no-changes"`)
}
