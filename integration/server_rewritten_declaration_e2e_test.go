//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
)

// The server stores a rewrite of each declaration below rather than the text
// it was given: a CHECK and a policy clause come back from their parse tree
// with parentheses and casts, an index predicate the same, a column default
// with its casts spelled out, and an unnamed CHECK, UNIQUE, EXCLUDE or foreign
// key under the name the server chose. Where one CREATE TABLE declares the
// same key twice, the server builds one constraint. A schema file identical to
// the migration that built the database compares unequal to it unless the
// comparison asks the server and names each unnamed constraint as the server
// does; without that, `migrate diff` and `schema apply` drop and recreate every
// one of them, or add a second foreign key beside the first
// (stokaro/ptah#3643, stokaro/ptah#3729, stokaro/ptah#3749).
var serverRewrittenDeclarations = []struct {
	name string
	sql  string
}{
	{
		name: "a CHECK over two comparisons",
		sql: `CREATE TABLE notes (id bigint PRIMARY KEY, owner text NOT NULL, n integer NOT NULL,
  CONSTRAINT notes_n_check CHECK (n > 0 AND owner <> ''));`,
	},
	{
		name: "column-level CHECKs, one named and one not",
		sql: `CREATE TABLE notes (id bigint PRIMARY KEY,
  kind text NOT NULL CONSTRAINT notes_kind_check CHECK (kind IN ('plugin')),
  n integer CHECK (n BETWEEN 1 AND 10));`,
	},
	{
		name: "a policy naming current_user",
		sql: `CREATE TABLE notes (id bigint PRIMARY KEY, owner text NOT NULL);
ALTER TABLE notes ENABLE ROW LEVEL SECURITY;
CREATE POLICY notes_owner ON notes USING (owner = current_user);`,
	},
	{
		name: "a policy with a cast and a setting",
		sql: `CREATE TABLE notes (id bigint PRIMARY KEY, owner text NOT NULL);
ALTER TABLE notes ENABLE ROW LEVEL SECURITY;
CREATE POLICY notes_agent ON notes
  USING (current_setting('app.agent', true) = 'on')
  WITH CHECK (id = nullif(current_setting('app.id', true), '')::bigint);`,
	},
	{
		// Each expression names its own table. The server resolves the name
		// against the table the object is on and stores it unqualified, so
		// the probe has to create its table under the same name
		// (stokaro/ptah#3654).
		name: "a CHECK, an index predicate and a policy naming their own table",
		sql: `CREATE TABLE clients (id bigint PRIMARY KEY, parent_id bigint, n integer NOT NULL,
  CONSTRAINT clients_n_check CHECK (clients.n > 0));
CREATE INDEX clients_parent_idx ON clients (parent_id) WHERE clients.parent_id IS NOT NULL;
ALTER TABLE clients ENABLE ROW LEVEL SECURITY;
CREATE POLICY clients_child_read ON clients
  USING (EXISTS (SELECT 1 FROM clients c2 WHERE c2.parent_id = clients.id));`,
	},
	{
		// The probe table takes the real table's name, and a subquery naming
		// the real table through its schema must still read the real table:
		// the server prints it unqualified, and so must the probe.
		name: "a policy reading its own table through the schema",
		sql: `CREATE TABLE clients (id bigint PRIMARY KEY, parent_id bigint);
ALTER TABLE clients ENABLE ROW LEVEL SECURITY;
CREATE POLICY clients_parent_read ON clients
  USING (EXISTS (SELECT 1 FROM public.clients c2 WHERE c2.parent_id = clients.id));`,
	},
	{
		// Each expression names its column through its schema and its table.
		// The server stores `owner`; on the probe's copy of the table, which
		// sits in pg_temp, it refuses `public.notes.owner`, so the probe sends
		// `notes.owner`.
		name: "a CHECK, an index and a policy naming their own table through the schema",
		sql: `CREATE TABLE notes (id bigint PRIMARY KEY, owner text, n integer NOT NULL,
  CONSTRAINT notes_n_check CHECK (public.notes.n > 0));
CREATE INDEX notes_owner_idx ON notes (lower(public.notes.owner)) WHERE public.notes.n > 1;
ALTER TABLE notes ENABLE ROW LEVEL SECURITY;
CREATE POLICY notes_owner_read ON notes USING ("public"."notes".owner = current_user);`,
	},
	{
		name: "a partial index predicate",
		sql: `CREATE TABLE sites (id bigint PRIMARY KEY, owner text NOT NULL, is_default boolean NOT NULL DEFAULT false, site_id bigint);
CREATE UNIQUE INDEX sites_default_idx ON sites (owner) WHERE is_default = true AND site_id IS NOT NULL;`,
	},
	{
		name: "column defaults the server casts",
		sql: `CREATE TABLE members (id bigint PRIMARY KEY,
  roles text[] NOT NULL DEFAULT ARRAY['administrator'],
  expires_at timestamptz NOT NULL DEFAULT now() + interval '24 hours',
  secret bytea NOT NULL DEFAULT ''::bytea);`,
	},
	{
		// PostgreSQL 18.6 names these a_plan_check, b_plan_check, c_check,
		// c_lo_check, d_lo_check, d_check, d_hi_check, e_check, h2_a_check and
		// h2_a_check1.
		name: "unnamed CHECKs, on a column and on the table",
		sql: `CREATE TABLE a (plan text, CHECK (plan IN ('x','y')));
CREATE TABLE b (plan text CHECK (plan IN ('x','y')));
CREATE TABLE c (lo int, hi int, CHECK (lo < hi));
ALTER TABLE c ADD CHECK (lo > 0);
CREATE TABLE d (lo int CHECK (lo > 0), hi int, CHECK (lo < hi), CHECK (hi > 0));
CREATE TABLE e (a int CHECK (a IS NULL OR b IS NOT NULL), b int);
CREATE TABLE h2 (a int CHECK (a > 0) CHECK (a < 10));`,
	},
	{
		// PostgreSQL 18.6 names these ex_r_excl, ex_r_excl1, ex3_lower_excl
		// and ex5_int4range_excl (stokaro/ptah#3749).
		name: "unnamed EXCLUDE constraints",
		sql: `CREATE TABLE ex (r int, EXCLUDE USING btree (r WITH =));
ALTER TABLE ex ADD EXCLUDE USING btree (r WITH =);
CREATE TABLE ex3 (t text, EXCLUDE USING btree (lower(t) WITH =));
CREATE TABLE ex5 (lo int, hi int, EXCLUDE USING gist (int4range(lo, hi) WITH &&));`,
	},
	{
		// PostgreSQL 18.6 prints these back as WHERE ((s > 0)), lower(t) WITH
		// =, WHERE ((n >= (0)::numeric)) and WHERE (((t)::text <> 'x'::text))
		// (stokaro/ptah#3767).
		name: "EXCLUDE elements and predicates the server rewrites",
		sql: `CREATE EXTENSION IF NOT EXISTS btree_gist;
CREATE TABLE ex4 (r int, s int, CONSTRAINT ex4_named EXCLUDE USING gist (r WITH =) WHERE (s > 0));
CREATE TABLE ex6 (t text, CONSTRAINT ex6_named EXCLUDE USING btree ((lower(t)) WITH =));
CREATE TABLE ex7 (r int, s int, EXCLUDE USING GIST (r WITH =, s WITH <>) WHERE (s > 0 AND r IS NOT NULL));
CREATE TABLE ex8 (lo int, hi int, n numeric, EXCLUDE USING gist (int4range(lo, hi) WITH &&) WHERE (n >= 0));
CREATE TABLE ex9 (t varchar(10), EXCLUDE USING btree (t WITH =) WHERE (t <> 'x'));`,
	},
	{
		// PostgreSQL 18.6 builds one index constraint for each table: the
		// primary key under the name f1_u, f2_n and f3_r_excl.
		name: "index constraints one CREATE TABLE declares twice",
		sql: `CREATE TABLE f1 (id int PRIMARY KEY, CONSTRAINT f1_u UNIQUE (id));
CREATE TABLE f2 (a int, UNIQUE (a), CONSTRAINT f2_n UNIQUE (a));
CREATE TABLE f3 (r int, EXCLUDE USING btree (r WITH =), EXCLUDE USING btree (r WITH =));`,
	},
	{
		// PostgreSQL 18.6 builds both constraints: g1_pkey and g1_id_key.
		name: "a UNIQUE an ALTER TABLE declares over the primary key",
		sql: `CREATE TABLE g1 (id int PRIMARY KEY);
ALTER TABLE g1 ADD UNIQUE (id);`,
	},
	{
		// PostgreSQL 18.6 builds both constraints: g2_a_key and g2_a_key1
		// (stokaro/ptah#3819).
		name: "a UNIQUE an ALTER TABLE declares again over one column",
		sql: `CREATE TABLE g2 (a int, UNIQUE (a));
ALTER TABLE g2 ADD UNIQUE (a);`,
	},
	{
		// PostgreSQL 18.6 keeps each key deferrable as written: dk1_pkey and
		// dk1_pos_key DEFERRABLE, dk1_r_excl and dk2_b_uq INITIALLY DEFERRED
		// too, and builds both keys over dk3.x, because a key that defers is
		// not the same key as one that does not (stokaro/ptah#3824).
		name: "deferrable keys",
		sql: `CREATE TABLE dk1 (id int PRIMARY KEY DEFERRABLE, pos int UNIQUE DEFERRABLE, r int,
  EXCLUDE USING btree (r WITH =) DEFERRABLE INITIALLY DEFERRED);
CREATE TABLE dk2 (a int, b int, CONSTRAINT dk2_pk PRIMARY KEY (a, b) DEFERRABLE,
  CONSTRAINT dk2_b_uq UNIQUE (b) DEFERRABLE INITIALLY DEFERRED);
CREATE TABLE dk3 (x int, UNIQUE (x) DEFERRABLE, UNIQUE (x));
CREATE TABLE dk4 (x int);
ALTER TABLE dk4 ADD CONSTRAINT dk4_x_key UNIQUE (x) DEFERRABLE INITIALLY DEFERRED;`,
	},
	{
		name: "an unnamed inline foreign key and table-level UNIQUE",
		sql: `CREATE TABLE tenants (id bigint PRIMARY KEY);
CREATE TABLE keys (id bigint PRIMARY KEY, tenant_id bigint NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
  code text, scope text, UNIQUE (code, scope));`,
	},
	{
		// PostgreSQL 18.6 makes each key deferrable, and INITIALLY DEFERRED
		// alone makes dc_b_fkey so too (stokaro/ptah#3818).
		name: "deferrable foreign keys",
		sql: `CREATE TABLE dp (id int PRIMARY KEY);
CREATE TABLE dc (a int REFERENCES dp (id) DEFERRABLE INITIALLY DEFERRED, b int, c int REFERENCES dp (id) DEFERRABLE,
  FOREIGN KEY (b) REFERENCES dp (id) INITIALLY DEFERRED);`,
	},
	{
		// PostgreSQL 18.6 names the column's key nd_a_key and keeps the
		// clause on it (stokaro/ptah#3821).
		name: "a column UNIQUE NULLS NOT DISTINCT",
		sql:  `CREATE TABLE nd (a int UNIQUE NULLS NOT DISTINCT, b int CONSTRAINT nd_b_uq UNIQUE NULLS NOT DISTINCT);`,
	},
	{
		// PostgreSQL 18.6 names the keys inc_x_y_key and inc_x_y_z_x1_key:
		// every column of the index, INCLUDE columns among them, with a
		// repeated one numbered (stokaro/ptah#3863).
		name: "unnamed UNIQUEs with INCLUDE columns",
		sql:  `CREATE TABLE inc (x int, y int, z int, UNIQUE (x) INCLUDE (y), UNIQUE (x, y) INCLUDE (z, x));`,
	},
	{
		// PostgreSQL 18.6 builds the CHECKs, then the keys, each in the order
		// the statement writes them, and a written name before a derived one
		// numbers it: ord_a_check is a > 0, ord_b_key the table's key and
		// ord_b_key1 the column's, and d's keys are ord_d_key1 and ord_d_key2
		// (stokaro/ptah#3858).
		name: "unnamed constraints named in the order the server builds them",
		sql: `CREATE TABLE ord (CHECK (a > 0), a int CHECK (a < 10), UNIQUE NULLS NOT DISTINCT (b), b int UNIQUE,
  CONSTRAINT ord_d_key UNIQUE (e), d int UNIQUE, e int, UNIQUE NULLS NOT DISTINCT (d));`,
	},
	{
		// PostgreSQL 18.6 names the column's key an3_x_key1, because the index
		// holds an3_x_key when the column takes its key (stokaro/ptah#3859).
		name: "a column an ALTER TABLE adds with a UNIQUE whose first name an index holds",
		sql: `CREATE TABLE an3 (id int PRIMARY KEY, y int);
CREATE UNIQUE INDEX an3_x_key ON an3 (y);
ALTER TABLE an3 ADD COLUMN x int UNIQUE;`,
	},
}

// serverRewrittenControls change one declaration of each family for real, so
// a comparison that stopped seeing differences at all would still pass the
// rows above and fail here.
var serverRewrittenControls = []struct {
	name       string
	migration  string
	schema     string
	wantInPlan string
}{
	{
		name:       "a CHECK bound moves",
		migration:  `CREATE TABLE notes (id bigint PRIMARY KEY, n integer NOT NULL, CONSTRAINT notes_n_check CHECK (n > 0));`,
		schema:     `CREATE TABLE notes (id bigint PRIMARY KEY, n integer NOT NULL, CONSTRAINT notes_n_check CHECK (n > 1));`,
		wantInPlan: "n > 1",
	},
	{
		// A plan from the file writes the qualifier, and one to a database
		// writes the server's `CHECK ((n > 1))`; both hold the bound.
		name:       "a CHECK naming its table through the schema moves its bound",
		migration:  `CREATE TABLE notes (id bigint PRIMARY KEY, n integer NOT NULL, CONSTRAINT notes_n_check CHECK (public.notes.n > 0));`,
		schema:     `CREATE TABLE notes (id bigint PRIMARY KEY, n integer NOT NULL, CONSTRAINT notes_n_check CHECK (public.notes.n > 1));`,
		wantInPlan: "n > 1",
	},
	{
		// The server stores `(editor = CURRENT_USER)`, so the row holds the
		// part both spellings share.
		name: "a policy naming its table through the schema compares another column",
		migration: `CREATE TABLE notes (id bigint PRIMARY KEY, owner text, editor text);
ALTER TABLE notes ENABLE ROW LEVEL SECURITY;
CREATE POLICY notes_owner_read ON notes USING (public.notes.owner = current_user);`,
		schema: `CREATE TABLE notes (id bigint PRIMARY KEY, owner text, editor text);
ALTER TABLE notes ENABLE ROW LEVEL SECURITY;
CREATE POLICY notes_owner_read ON notes USING (public.notes.editor = current_user);`,
		wantInPlan: "editor = ",
	},
	{
		name:       "an unnamed CHECK bound moves",
		migration:  `CREATE TABLE c (lo int, hi int, CHECK (lo < hi));`,
		schema:     `CREATE TABLE c (lo int, hi int, CHECK (lo <= hi));`,
		wantInPlan: "lo <= hi",
	},
	{
		name:       "an unnamed EXCLUDE's operator changes",
		migration:  `CREATE TABLE ex5 (lo int, hi int, EXCLUDE USING gist (int4range(lo, hi) WITH &&));`,
		schema:     `CREATE TABLE ex5 (lo int, hi int, EXCLUDE USING gist (int4range(lo, hi) WITH -|-));`,
		wantInPlan: "-|-",
	},
	{
		// The column is an integer so that the bound reads the same in the
		// file and in the server's `WHERE ((hi >= 1))`: a plan from the file
		// to the database adds the database's spelling.
		name:       "an EXCLUDE predicate bound moves",
		migration:  `CREATE TABLE ex8 (lo int, hi int, EXCLUDE USING gist (int4range(lo, hi) WITH &&) WHERE (hi >= 0));`,
		schema:     `CREATE TABLE ex8 (lo int, hi int, EXCLUDE USING gist (int4range(lo, hi) WITH &&) WHERE (hi >= 1));`,
		wantInPlan: "hi >= 1",
	},
	{
		name: "a policy names another setting",
		migration: `CREATE TABLE notes (id bigint PRIMARY KEY);
ALTER TABLE notes ENABLE ROW LEVEL SECURITY;
CREATE POLICY notes_agent ON notes USING (current_setting('app.agent', true) = 'on');`,
		schema: `CREATE TABLE notes (id bigint PRIMARY KEY);
ALTER TABLE notes ENABLE ROW LEVEL SECURITY;
CREATE POLICY notes_agent ON notes USING (current_setting('app.robot', true) = 'on');`,
		wantInPlan: "app.robot",
	},
	{
		name: "an index predicate loses a term",
		migration: `CREATE TABLE sites (id bigint PRIMARY KEY, owner text NOT NULL, is_default boolean NOT NULL, site_id bigint);
CREATE UNIQUE INDEX sites_default_idx ON sites (owner) WHERE is_default = true AND site_id IS NOT NULL;`,
		schema: `CREATE TABLE sites (id bigint PRIMARY KEY, owner text NOT NULL, is_default boolean NOT NULL, site_id bigint);
CREATE UNIQUE INDEX sites_default_idx ON sites (owner) WHERE is_default = true;`,
		wantInPlan: "sites_default_idx",
	},
	{
		name:       "a foreign key becomes deferrable",
		migration:  `CREATE TABLE dp (id int PRIMARY KEY); CREATE TABLE dc (a int REFERENCES dp (id));`,
		schema:     `CREATE TABLE dp (id int PRIMARY KEY); CREATE TABLE dc (a int REFERENCES dp (id) DEFERRABLE INITIALLY DEFERRED);`,
		wantInPlan: "DEFERRABLE INITIALLY DEFERRED",
	},
	{
		name:       "a column UNIQUE treats NULLs as equal",
		migration:  `CREATE TABLE nd (a int UNIQUE);`,
		schema:     `CREATE TABLE nd (a int UNIQUE NULLS NOT DISTINCT);`,
		wantInPlan: "NULLS NOT DISTINCT",
	},
	{
		name:       "a UNIQUE starts deferring its check",
		migration:  `CREATE TABLE dk5 (x int, CONSTRAINT dk5_x_key UNIQUE (x));`,
		schema:     `CREATE TABLE dk5 (x int, CONSTRAINT dk5_x_key UNIQUE (x) DEFERRABLE INITIALLY DEFERRED);`,
		wantInPlan: "DEFERRABLE INITIALLY DEFERRED",
	},
	{
		name:       "a primary key stops deferring its check",
		migration:  `CREATE TABLE dk6 (id int PRIMARY KEY DEFERRABLE);`,
		schema:     `CREATE TABLE dk6 (id int PRIMARY KEY);`,
		wantInPlan: "dk6_pkey",
	},
	{
		name:       "an unnamed UNIQUE changes its INCLUDE columns",
		migration:  `CREATE TABLE inc (x int, y int, z int, UNIQUE (x) INCLUDE (y));`,
		schema:     `CREATE TABLE inc (x int, y int, z int, UNIQUE (x) INCLUDE (z));`,
		wantInPlan: "inc_x_z_key",
	},
	{
		name:       "a default interval grows",
		migration:  `CREATE TABLE members (id bigint PRIMARY KEY, expires_at timestamptz DEFAULT now() + interval '24 hours');`,
		schema:     `CREATE TABLE members (id bigint PRIMARY KEY, expires_at timestamptz DEFAULT now() + interval '48 hours');`,
		wantInPlan: "48",
	},
}

// writeRewrittenMigrationProject writes a hashed Atlas directory holding one
// migration and a schema file beside it, and returns both paths.
func writeRewrittenMigrationProject(c *qt.C, migration, schema string) (dir, schemaPath string) {
	c.Helper()
	root := c.TempDir()
	dir = filepath.Join(root, "migrations")
	c.Assert(os.MkdirAll(dir, 0o755), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "20260101000000_init.sql"), []byte(migration+"\n"), 0o600), qt.IsNil) // #nosec G703 -- the path is c.TempDir() plus a constant name
	schemaPath = filepath.Join(root, "schema.sql")
	c.Assert(os.WriteFile(schemaPath, []byte(schema+"\n"), 0o600), qt.IsNil) // #nosec G703 -- the path is c.TempDir() plus a constant name
	out, err := runCompatVerb("migrate", "hash", "--dir", "file://"+dir)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	return dir, schemaPath
}

// databaseBuiltFrom returns a scratch database the SQL was run on.
func databaseBuiltFrom(c *qt.C, sql string) string {
	c.Helper()
	target, _ := scratchReplayDatabase(c)
	conn, err := dbschema.ConnectToDatabase(c.Context(), target)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	_, err = conn.ExecContext(c.Context(), sql)
	c.Assert(err, qt.IsNil)
	return target
}

// TestMigrateDiffFindsAServerRewrittenDeclarationSyncedE2E replays a directory
// whose one migration is byte-identical to the schema file, and diffs: the
// directory is synced.
func TestMigrateDiffFindsAServerRewrittenDeclarationSyncedE2E(t *testing.T) {
	for _, test := range serverRewrittenDeclarations {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir, schema := writeRewrittenMigrationProject(c, test.sql, test.sql)
			dev, _ := scratchReplayDatabase(c)

			out, err := runCompatVerb("migrate", "diff", "--dir", "file://"+dir,
				"--to", compatSourceFile(schema), "--dev-url", dev, "--dry-run")

			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			c.Assert(out, qt.Contains, "The migration directory is synced with the desired state")
		})
	}
}

// TestSchemaApplyFindsAServerRewrittenDeclarationSyncedE2E plans the native
// apply of a schema file against the database the same SQL built: nothing is
// planned.
func TestSchemaApplyFindsAServerRewrittenDeclarationSyncedE2E(t *testing.T) {
	for _, test := range serverRewrittenDeclarations {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, schema := writeRewrittenMigrationProject(c, test.sql, test.sql)
			target := databaseBuiltFrom(c, test.sql)

			out := runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--dry-run")

			c.Assert(out, qt.Contains, "Schema is synced")
		})
	}
}

// TestMigrationsGenerateReplayFindsAServerRewrittenDeclarationSyncedE2E is the
// native counterpart of the migrate diff rows: the directory is replayed on the
// dev database and compared with the schema file, and no migration is written.
func TestMigrationsGenerateReplayFindsAServerRewrittenDeclarationSyncedE2E(t *testing.T) {
	for _, test := range serverRewrittenDeclarations {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir, schema := writeRewrittenMigrationProject(c, test.sql, test.sql)
			dev, _ := scratchReplayDatabase(c)

			out := runPtahNative(c, "migrations", "generate", "--schema-file", schema,
				"--migrations-dir", dir, "--replay", "--dev-url", dev, "--dir-format", "atlas")

			c.Assert(out, qt.Contains, "no migration files generated")
			entries, err := os.ReadDir(dir)
			c.Assert(err, qt.IsNil)
			c.Assert(entries, qt.HasLen, 2)
		})
	}
}

// TestMigrateDiffPlansAServerRewrittenDeclarationThatChangedE2E is the control
// for the migrate diff rows: a declaration that really changed is planned.
func TestMigrateDiffPlansAServerRewrittenDeclarationThatChangedE2E(t *testing.T) {
	for _, test := range serverRewrittenControls {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir, schema := writeRewrittenMigrationProject(c, test.migration, test.schema)
			dev, _ := scratchReplayDatabase(c)

			out, err := runCompatVerb("migrate", "diff", "--dir", "file://"+dir,
				"--to", compatSourceFile(schema), "--dev-url", dev, "--dry-run")

			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			c.Assert(out, qt.Contains, test.wantInPlan)
		})
	}
}

// TestSchemaApplyPlansAServerRewrittenDeclarationThatChangedE2E is the control
// for the schema apply rows.
func TestSchemaApplyPlansAServerRewrittenDeclarationThatChangedE2E(t *testing.T) {
	for _, test := range serverRewrittenControls {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, schema := writeRewrittenMigrationProject(c, test.migration, test.schema)
			target := databaseBuiltFrom(c, test.migration)

			out := runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--dry-run")

			c.Assert(out, qt.Contains, test.wantInPlan)
		})
	}
}
