//go:build integration

package integration_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

const renameLiveSQL = `
CREATE TABLE contacts (id integer PRIMARY KEY, address text NOT NULL);
CREATE UNIQUE INDEX contact_address ON contacts (address);
`

const renameDesiredSQL = `
-- atlas:renamed_from contacts
CREATE TABLE customers (
  id integer PRIMARY KEY,
  -- atlas:renamed_from address
  email text NOT NULL
);
CREATE UNIQUE INDEX contact_address ON customers (email);
`

const renameDesiredHCL = `
schema "main" {}

table "customers" {
  schema = schema.main
  renamed_from = "contacts"

  column "id" {
    type = integer
    null = false
  }
  column "email" {
    renamed_from = "address"
    type = text
    null = false
  }
  primary_key {
    columns = [column.id]
  }
  index "contact_address" {
    columns = [column.email]
    unique = true
  }
}
`

const insertRenameRows = "INSERT INTO contacts VALUES (7, 'a@example.test'), (12, 'b@example.test');\n"

const (
	renameSourceRows = "SELECT group_concat(id || ':' || address, ',') FROM (SELECT * FROM contacts ORDER BY id)"
	renameTargetRows = "SELECT group_concat(id || ':' || email, ',') FROM (SELECT * FROM customers ORDER BY id)"
)

func checkDeclaredRenameRows(c *qt.C, db *sql.DB, query string) {
	c.Helper()
	var values string
	c.Assert(db.QueryRowContext(c.Context(), query).Scan(&values), qt.IsNil)
	c.Assert(values, qt.Equals, "7:a@example.test,12:b@example.test")
}

func checkDeclaredRenameSQL(c *qt.C, plan string) {
	c.Helper()
	c.Assert(strings.Count(plan, " RENAME TO "), qt.Equals, 1, qt.Commentf("%s", plan))
	c.Assert(strings.Count(plan, " RENAME COLUMN "), qt.Equals, 1, qt.Commentf("%s", plan))
	c.Assert(plan, qt.Not(qt.Contains), "DROP ")
	c.Assert(plan, qt.Not(qt.Contains), "CREATE ")
}

func TestDeclaredRenamesApplyE2E(t *testing.T) {
	nativeArgs := func(url, path string) []string {
		return []string{"schema", "apply", "--db-url", url, "--schema-file", path}
	}
	compatArgs := func(url, path string) []string {
		return []string{"schema", "apply", "--url", url, "--to", "file://" + filepath.ToSlash(path), "--dev-url", "sqlite://dev?mode=memory"}
	}
	const nativeSynced = "Schema is synced, no changes to be made.\n"
	for _, test := range []struct {
		name, extension, declaration, synced string
		binary                               clirun.Target
		args                                 func(url, path string) []string
	}{
		{name: "native with SQL", extension: ".sql", declaration: renameDesiredSQL, binary: clirun.Ptah, args: nativeArgs, synced: nativeSynced},
		{name: "native with HCL", extension: ".hcl", declaration: renameDesiredHCL, binary: clirun.Ptah, args: nativeArgs, synced: nativeSynced},
		{name: "compatibility with HCL", extension: ".hcl", declaration: renameDesiredHCL, binary: clirun.Compat, args: compatArgs,
			synced: "Schema is synced, no changes to be made\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			f := newSQLiteCarryFixture(c, renameLiveSQL+insertRenameRows, renameDesiredSQL)
			dir := filepath.Dir(f.schema)
			path := filepath.Join(dir, "desired"+test.extension)
			c.Assert(os.WriteFile(path, []byte(test.declaration), 0o600), qt.IsNil)
			run := func(flags ...string) clirun.Result {
				return clirun.Run(c, test.binary, clirun.Options{Dir: dir}, append(test.args(f.url, path), flags...)...)
			}

			preview := run("--dry-run")
			c.Assert(preview.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", preview.Stdout, preview.Stderr))
			checkDeclaredRenameSQL(c, preview.Stdout)
			checkDeclaredRenameRows(c, f.db, renameSourceRows)

			applied := run("--auto-approve")
			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", applied.Stdout, applied.Stderr))
			checkDeclaredRenameRows(c, f.db, renameTargetRows)
			var indexedColumn string
			c.Assert(f.db.QueryRowContext(c.Context(), "SELECT name FROM pragma_index_info('contact_address')").Scan(&indexedColumn), qt.IsNil)
			c.Assert(indexedColumn, qt.Equals, "email")

			again := run("--dry-run")
			c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", again.Stdout, again.Stderr))
			c.Assert(again.Stdout, qt.Equals, test.synced)
		})
	}
}

func TestDeclaredRenameSplitSelectionE2E(t *testing.T) {
	c := qt.New(t)
	f := newSQLiteCarryFixture(c, renameLiveSQL+insertRenameRows, renameDesiredSQL)
	for _, selector := range [][]string{{"--exclude", "contacts"}, {"--exclude", "customers"}, {"--include", "contacts"}} {
		args := []string{"schema", "apply", "--db-url", f.url, "--schema-file", f.schema, "--auto-approve"}
		preview := runPtahIn(c, append(args, selector...)...)
		c.Assert(preview.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("%s", preview.Stdout))
		c.Assert(preview.Stderr, qt.Contains, "renamed_from")
		checkDeclaredRenameRows(c, f.db, renameSourceRows)
	}
}

func TestDeclaredRenameRefusesExistingDestinationE2E(t *testing.T) {
	c := qt.New(t)
	f := newSQLiteCarryFixture(c, renameLiveSQL+insertRenameRows+`
CREATE TABLE customers (id integer PRIMARY KEY, email text NOT NULL);
INSERT INTO customers VALUES (13, 'target@example.test');
`, renameDesiredSQL)
	result := runPtahIn(c, "schema", "apply", "--db-url", f.url, "--schema-file", f.schema, "--auto-approve")
	c.Assert(result.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("%s", result.Stdout))
	c.Assert(result.Stderr, qt.Contains, "renamed_from")
	checkDeclaredRenameRows(c, f.db, renameSourceRows)
	var target string
	c.Assert(f.db.QueryRowContext(c.Context(), renameTargetRows).Scan(&target), qt.IsNil)
	c.Assert(target, qt.Equals, "13:target@example.test")
}

func TestDeclaredRenamesRetargetSQLiteForeignKeyInLegacyModeE2E(t *testing.T) {
	c := qt.New(t)
	f := newSQLiteCarryFixture(c, renameLiveSQL+insertRenameRows+`
CREATE TABLE orders (id integer PRIMARY KEY, customer_id integer REFERENCES contacts(id));
INSERT INTO orders VALUES (3, 7);
`, renameDesiredSQL+`
CREATE TABLE orders (id integer PRIMARY KEY, customer_id integer REFERENCES customers(id));
`)
	url := f.url + "?_pragma=legacy_alter_table(1)&_pragma=foreign_keys(0)"
	result := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", f.schema, "--auto-approve")
	c.Assert(result.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", result.Stdout, result.Stderr))
	checkDeclaredRenameRows(c, f.db, renameTargetRows)
	var target string
	c.Assert(f.db.QueryRowContext(c.Context(), `SELECT "table" FROM pragma_foreign_key_list('orders')`).Scan(&target), qt.IsNil)
	c.Assert(target, qt.Equals, "customers")
}

func TestDeclaredRenamesKeepPostgresForeignKeyE2E(t *testing.T) {
	c := qt.New(t)
	url := postgresScratchDevURL(c, "renamed_from")
	db, err := sql.Open("pgx", url)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(db.Close(), qt.IsNil) })
	_, err = db.ExecContext(c.Context(), `
CREATE TABLE public."Old.Contacts" ("Old-ID" bigint PRIMARY KEY, email text);
CREATE TABLE public.orders (
  id bigint PRIMARY KEY,
  customer_id bigint NOT NULL,
  CONSTRAINT orders_customer_fk FOREIGN KEY (customer_id) REFERENCES public."Old.Contacts" ("Old-ID")
);
INSERT INTO public."Old.Contacts" VALUES (2, 'kept@example.test');
INSERT INTO public.orders VALUES (1, 2);
`)
	c.Assert(err, qt.IsNil)
	keyOID := func() int64 {
		var oid int64
		c.Assert(db.QueryRowContext(c.Context(), "SELECT oid FROM pg_constraint WHERE conrelid = 'public.orders'::regclass AND conname = 'orders_customer_fk'").Scan(&oid), qt.IsNil)
		return oid
	}
	before := keyOID()
	path := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(path, []byte(`
-- atlas:renamed_from "Old.Contacts"
CREATE TABLE public.customers (
  -- atlas:renamed_from "Old-ID"
  id bigint PRIMARY KEY,
  email text
);
CREATE TABLE public.orders (
  id bigint PRIMARY KEY,
  customer_id bigint NOT NULL,
  CONSTRAINT orders_customer_fk FOREIGN KEY (customer_id) REFERENCES public.customers (id)
);
`), 0o600), qt.IsNil)
	plan := filepath.Join(c.TempDir(), "rename.plan.json")
	preview := runPtahIn(c, "schema", "plan", "--db-url", url, "--schema-file", path, "--output", plan)
	c.Assert(preview.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", preview.Stdout, preview.Stderr))
	checkDeclaredRenameSQL(c, preview.Stdout)
	applied := runPtahIn(c, "schema", "apply", "--db-url", url, "--plan", plan, "--auto-approve")
	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", applied.Stdout, applied.Stderr))
	c.Assert(keyOID(), qt.Equals, before)
	var address string
	c.Assert(db.QueryRowContext(c.Context(), `SELECT customers.email FROM public.orders JOIN public.customers
  ON orders.customer_id = customers.id WHERE orders.id = 1`).Scan(&address), qt.IsNil)
	c.Assert(address, qt.Equals, "kept@example.test")
}

func TestDeclaredRenamesKeepDataWhenConversionsCannotBeCheckedE2E(t *testing.T) {
	c := qt.New(t)
	url := postgresScratchDevURL(c, "rename_conversion")
	db, err := sql.Open("pgx", url)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(db.Close(), qt.IsNil) })
	_, err = db.ExecContext(c.Context(), `CREATE TABLE contacts (amount numeric(8,2));
INSERT INTO contacts VALUES (1.25);`)
	c.Assert(err, qt.IsNil)
	dir := c.TempDir()
	path, plan := filepath.Join(dir, "schema.sql"), filepath.Join(dir, "rename.plan.json")
	const desired = `-- atlas:renamed_from contacts
CREATE TABLE customers (
  -- atlas:renamed_from amount
  total numeric(8,1)
);`
	c.Assert(os.WriteFile(path, []byte(desired), 0o600), qt.IsNil)
	refused := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", path, "--auto-approve")
	c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("%s", refused.Stdout))
	c.Assert(refused.Stderr, qt.Contains, "apply the rename and conversion in separate changes")

	c.Assert(os.WriteFile(path, []byte(strings.Replace(desired, "numeric(8,1)", "numeric(10,2)", 1)), 0o600), qt.IsNil)
	refused = runPtahIn(c, "schema", "plan", "--db-url", url, "--schema-file", path, "--output", plan)
	c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("%s", refused.Stdout))
	c.Assert(refused.Stderr, qt.Contains, "save the rename and conversion in separate plans")
	_, err = os.Stat(plan)
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
	var amount string
	c.Assert(db.QueryRowContext(c.Context(), "SELECT amount::text FROM contacts").Scan(&amount), qt.IsNil)
	c.Assert(amount, qt.Equals, "1.25")
}

func TestDeclaredRenamesKeepMySQLFamilyRowsE2E(t *testing.T) {
	for _, engine := range []dbtarget.Engine{dbtarget.MySQL, dbtarget.MariaDB} {
		t.Run(engine.String(), func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine)
			// These engines need a bounded string for the unique index.
			live := strings.ReplaceAll(renameLiveSQL, "text NOT NULL", "varchar(255) NOT NULL")
			desired := strings.ReplaceAll(renameDesiredSQL, "text NOT NULL", "varchar(255) NOT NULL")
			// CI grants the test account access to private ptah_rt_* databases.
			name, url := scratch.builtAs(c, "rt_renamed_from", live+insertRenameRows)
			db, err := sql.Open("mysql", mySQLDSNForDatabase(c, scratch.adminDSN, name))
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() { c.Check(db.Close(), qt.IsNil) })
			path := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(path, []byte(desired), 0o600), qt.IsNil)

			args := []string{"schema", "apply", "--db-url", url, "--schema-file", path}
			preview := runPtahIn(c, append(slices.Clone(args), "--dry-run")...)
			c.Assert(preview.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", preview.Stdout, preview.Stderr))
			checkDeclaredRenameSQL(c, preview.Stdout)
			applied := runPtahIn(c, append(slices.Clone(args), "--auto-approve")...)
			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", applied.Stdout, applied.Stderr))
			var values string
			c.Assert(db.QueryRowContext(c.Context(), `SELECT GROUP_CONCAT(CONCAT(id, ':', email) ORDER BY id) FROM customers`).Scan(&values), qt.IsNil)
			c.Assert(values, qt.Equals, "7:a@example.test,12:b@example.test")
		})
	}
}

func TestDeclaredRenamesMigrateDiffE2E(t *testing.T) {
	c := qt.New(t)
	f := newSQLiteCarryFixture(c, renameLiveSQL+insertRenameRows, renameDesiredSQL)
	dir := diffEngineSteps(c, "", "sqlite://dev?mode=memory", []string{renameLiveSQL, renameDesiredSQL})
	pairs := readMigrationPairs(c, dir)
	c.Assert(pairs, qt.HasLen, 2)
	checkDeclaredRenameSQL(c, pairs[1].Up)
	checkDeclaredRenameSQL(c, pairs[1].Down)
	_, err := f.db.ExecContext(c.Context(), pairs[1].Up)
	c.Assert(err, qt.IsNil)
	checkDeclaredRenameRows(c, f.db, renameTargetRows)
	_, err = f.db.ExecContext(c.Context(), pairs[1].Down)
	c.Assert(err, qt.IsNil)
	checkDeclaredRenameRows(c, f.db, renameSourceRows)
}
