//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/cli/atlas"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/devdocker"
	"ptah.run/internal/envbool/envbooltest"
	"ptah.run/internal/replaytrust"
)

// A migration directory that creates its application role in a DO block,
// grants it a schema privilege and defines a function is ordinary, and the
// pinned community binary replays it on any dev database. Ptah replays it on a
// docker:// server it provisioned, whose whole realm is the run's own, and
// still refuses it on a server the operator named, where the role would
// outlive the run: measured, the community binary leaves the role behind on
// such a server.
//
// Only a run that provisions a server can tell the two apart. The guard reads
// what the provisioner recorded about the server, not the operator's spelling
// of the URL, and every consumer has resolved the docker URL to an ordinary one
// before its replay starts.

// devReplayDockerURL names a database no fallback produces, so a run that
// passes can only have replayed on the provisioned server.
const devReplayDockerURL = "docker://postgres/16-alpine/ptahreplay"

// writeServerWideReplayDir writes a hashed Atlas directory whose first
// migration creates role in a DO block. The role name is the caller's, so a
// run against a shared server cannot collide with another test's.
func writeServerWideReplayDir(c *qt.C, role string) (dir, schema string) {
	c.Helper()
	root := c.TempDir()
	dir = filepath.Join(root, "migrations")
	c.Assert(os.MkdirAll(dir, 0o755), qt.IsNil)
	files := map[string]string{
		"20240101000000_roles.sql": fmt.Sprintf(`DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '%[1]s') THEN
    CREATE ROLE %[1]s NOLOGIN NOSUPERUSER NOBYPASSRLS;
  END IF;
END
$$;
GRANT USAGE ON SCHEMA public TO %[1]s;
`, role),
		"20240101000001_orders.sql": fmt.Sprintf(`CREATE TABLE orders (
    id    bigint PRIMARY KEY,
    total integer NOT NULL
);
CREATE FUNCTION order_count() RETURNS bigint LANGUAGE sql STABLE AS $$ SELECT count(*) FROM orders $$;
GRANT SELECT ON orders TO %[1]s;
`, role),
	}
	for name, body := range files {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600), qt.IsNil)
	}
	_, err := runCompatVerb("migrate", "hash", "--dir", "file://"+dir)
	c.Assert(err, qt.IsNil)

	schema = filepath.Join(root, "schema.sql")
	c.Assert(os.WriteFile(schema, []byte(`CREATE TABLE orders (
    id    bigint PRIMARY KEY,
    total integer NOT NULL
);
CREATE FUNCTION order_count() RETURNS bigint LANGUAGE sql STABLE AS $$ SELECT count(*) FROM orders $$;
`), 0o600), qt.IsNil)
	return dir, schema
}

func TestDevDockerReplayRunsServerWideStatements(t *testing.T) {
	c := qt.New(t)
	dir, schema := writeServerWideReplayDir(c, "ptah_replay_app")

	out, err := runCompatVerb("migrate", "validate", "--dir", "file://"+dir, "--dev-url", devReplayDockerURL)
	c.Assert(err, qt.IsNil, qt.Commentf("migrate validate output:\n%s", out))

	out, err = runCompatVerb(
		"migrate", "diff",
		"--dir", "file://"+dir,
		"--to", "file://"+schema,
		"--dev-url", devReplayDockerURL,
	)
	c.Assert(err, qt.IsNil, qt.Commentf("migrate diff output:\n%s", out))
	// The desired file declares what the directory builds, so a diff that
	// replayed the whole directory writes no migration.
	entries, err := os.ReadDir(dir)
	c.Assert(err, qt.IsNil)
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	c.Assert(names, qt.DeepEquals, []string{
		"20240101000000_roles.sql",
		"20240101000001_orders.sql",
		"atlas.sum",
	})

	native := runPtahNative(c,
		"migrations", "validate",
		"--migrations-dir", dir,
		"--dir-format", "atlas",
		"--dev-url", devReplayDockerURL,
	)
	c.Assert(native, qt.Contains, "migration SQL validated on dev database")
}

// TestDevReplayOnANamedServerRefusesServerWideStatements is the control: the
// same directory on a server the operator named is refused at its first
// migration, and the role it would have created is not on the server. The
// refusal names the two ways to the server realm, which lifts it, and the
// trust declaration, which lifts it without the realm, on both binaries.
func TestDevReplayOnANamedServerRefusesServerWideStatements(t *testing.T) {
	c := qt.New(t)
	envbooltest.Unset(devdocker.DisposableServerEnvVar)(t)
	envbooltest.Unset(replaytrust.EnvVar)(t)
	role := fmt.Sprintf("ptah_replay_named_%d", time.Now().UnixNano())
	dir, _ := writeServerWideReplayDir(c, role)
	devURL, admin := scratchReplayDatabase(c)

	_, err := runCompatVerb("migrate", "validate", "--dir", "file://"+dir, "--dev-url", devURL)
	native, nativeErr := runPtahNativeWithError(
		"migrations", "validate", "--migrations-dir", dir, "--dir-format", "atlas", "--dev-url", devURL,
	)

	refusal := `postgres migration replay rejects DO sublanguage because its effects cannot be confined to the disposable database realm; ` +
		`if nothing else uses this server, declare it disposable with PTAH_DEV_SERVER_DISPOSABLE=1, or use a docker:// or docker\+<driver>:// dev URL; ` +
		`if you trust this SQL to run with the dev connection's privileges, set PTAH_TRUST_REPLAY_SQL=1\nSQL: DO .*`
	c.Assert(err, qt.ErrorMatches, `(?s).*replay migration 20240101000000 on dev database: .*`+refusal)
	c.Assert(nativeErr, qt.ErrorMatches, `(?s).*`+refusal, qt.Commentf("%s", native))
	var roles int
	c.Assert(admin.QueryRowContext(c.Context(),
		"SELECT count(*) FROM pg_roles WHERE rolname = $1", role,
	).Scan(&roles), qt.IsNil)
	c.Assert(roles, qt.Equals, 0)
}

// scratchReplayDatabase creates a database of its own on the PostgreSQL test
// server and returns its URL with an admin connection to the server. A replay
// empties the dev database it is given, so it must not be handed the shared
// one.
func scratchReplayDatabase(c *qt.C) (string, *dbschema.DatabaseConnection) {
	c.Helper()
	adminURL := dbtarget.URL(c, dbtarget.PostgreSQL)
	admin, err := dbschema.ConnectToDatabase(c.Context(), adminURL)
	c.Assert(err, qt.IsNil)
	name := fmt.Sprintf("ptah_replay_%d", time.Now().UnixNano())
	_, err = admin.ExecContext(c.Context(), `CREATE DATABASE "`+name+`"`)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		_, dropErr := admin.ExecContext(context.Background(), `DROP DATABASE IF EXISTS "`+name+`" WITH (FORCE)`)
		c.Check(dropErr, qt.IsNil)
		dbschema.CloseAndWarn(admin)
	})
	parsed, err := url.Parse(adminURL)
	c.Assert(err, qt.IsNil)
	parsed.Path = "/" + name
	parsed.RawPath = ""
	return parsed.String(), admin
}

// serverWideReplayFixture is the directory above, a schema file it builds, a
// scratch dev database on the PostgreSQL test server and a scratch target the
// apply rows plan against, with the role the directory creates and an admin
// connection to the server that reads its roles back.
type serverWideReplayFixture struct {
	dir, schema, devURL, targetURL, role string
	admin                                *dbschema.DatabaseConnection
}

// newServerWideReplayFixture prepares a run on a server the run neither owns
// nor trusts the SQL on: both declarations are unset, and a test sets the one
// it is about. The role the directory creates is a server object and outlives
// the scratch databases, so it is dropped after them.
func newServerWideReplayFixture(c *qt.C, prefix string) serverWideReplayFixture {
	c.Helper()
	role := fmt.Sprintf("%s_%d", prefix, time.Now().UnixNano())
	adminURL := dbtarget.URL(c, dbtarget.PostgreSQL)
	admin, err := dbschema.ConnectToDatabase(c.Context(), adminURL)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		_, dropErr := admin.ExecContext(context.Background(), `DROP ROLE IF EXISTS "`+role+`"`)
		c.Check(dropErr, qt.IsNil)
		dbschema.CloseAndWarn(admin)
	})
	dir, schema := writeServerWideReplayDir(c, role)
	devURL, _ := scratchReplayDatabase(c)
	targetURL, _ := scratchReplayDatabase(c)
	envbooltest.Unset(devdocker.DisposableServerEnvVar)(c)
	envbooltest.Unset(replaytrust.EnvVar)(c)
	return serverWideReplayFixture{dir: dir, schema: schema, devURL: devURL, targetURL: targetURL, role: role, admin: admin}
}

// newDeclaredReplayFixture prepares a run with PTAH_DEV_SERVER_DISPOSABLE set.
func newDeclaredReplayFixture(c *qt.C) serverWideReplayFixture {
	c.Helper()
	fx := newServerWideReplayFixture(c, "ptah_replay_declared")
	envbooltest.Set(devdocker.DisposableServerEnvVar, "1")(c)
	return fx
}

// roles counts the roles on the server named fx.role.
func (fx serverWideReplayFixture) roles(c *qt.C) int {
	c.Helper()
	var count int
	c.Assert(fx.admin.QueryRowContext(c.Context(),
		"SELECT count(*) FROM pg_roles WHERE rolname = $1", fx.role,
	).Scan(&count), qt.IsNil)
	return count
}

// devObjects counts the relations and routines in the dev database outside
// the system schemas: what a replay wrote there and its cleanup left.
func (fx serverWideReplayFixture) devObjects(c *qt.C) int {
	c.Helper()
	dev, err := dbschema.ConnectToDatabase(c.Context(), fx.devURL)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(dev)
	var count int
	c.Assert(dev.QueryRowContext(c.Context(), `SELECT
	(SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
	  WHERE n.nspname NOT IN ('pg_catalog', 'information_schema') AND n.nspname NOT LIKE 'pg_toast%')
	+ (SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
	  WHERE n.nspname NOT IN ('pg_catalog', 'information_schema'))`,
	).Scan(&count), qt.IsNil)
	return count
}

// serverWideReplayCompatCommands are the ptah-compat commands that replay the
// directory [writeServerWideReplayDir] writes on the dev database, invoked
// against a fixture. Each replays both migrations, so on a server the run
// neither owns nor trusts the SQL on, each is refused at the DO block.
var serverWideReplayCompatCommands = []struct {
	name   string
	policy atlascompatpolicy.Policy
	args   func(fx serverWideReplayFixture) []string
}{
	{
		name: "migrate validate",
		args: func(fx serverWideReplayFixture) []string {
			return []string{"migrate", "validate", "--dir", "file://" + fx.dir, "--dev-url", fx.devURL}
		},
	},
	{
		// Strict compatibility keeps the replay on this surface instead of
		// forwarding it to the native command, and keeps the declaration:
		// the pinned community binary replays these statements anywhere.
		name:   "migrate validate under strict compatibility",
		policy: atlascompatpolicy.StrictCE(),
		args: func(fx serverWideReplayFixture) []string {
			return []string{"migrate", "validate", "--dir", "file://" + fx.dir, "--dev-url", fx.devURL}
		},
	},
	{
		name: "migrate diff",
		args: func(fx serverWideReplayFixture) []string {
			return []string{
				"migrate", "diff", "--dir", "file://" + fx.dir,
				"--to", "file://" + fx.schema, "--dev-url", fx.devURL,
			}
		},
	},
	{
		name: "migrate lint",
		args: func(fx serverWideReplayFixture) []string {
			return []string{"migrate", "lint", "--dir", "file://" + fx.dir, "--dev-url", fx.devURL, "--latest", "2"}
		},
	},
	{
		name: "schema inspect",
		args: func(fx serverWideReplayFixture) []string {
			return []string{"schema", "inspect", "--url", "file://" + fx.dir, "--dev-url", fx.devURL}
		},
	},
	{
		name: "schema diff",
		args: func(fx serverWideReplayFixture) []string {
			return []string{
				"schema", "diff", "--from", "file://" + fx.dir,
				"--to", "file://" + fx.schema, "--dev-url", fx.devURL,
			}
		},
	},
	{
		name: "schema apply",
		args: func(fx serverWideReplayFixture) []string {
			return []string{
				"schema", "apply", "--url", fx.targetURL, "--to", "file://" + fx.dir,
				"--dev-url", fx.devURL, "--dry-run",
			}
		},
	},
}

// TestDevReplayOnADeclaredServerRunsServerWideStatementsCompat drives every
// ptah-compat command that replays a migration directory against a server the
// operator declared disposable. Without the declaration the same directory is
// refused at its first migration (the test above); with it, each command
// replays both migrations.
func TestDevReplayOnADeclaredServerRunsServerWideStatementsCompat(t *testing.T) {
	for _, test := range serverWideReplayCompatCommands {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			fx := newDeclaredReplayFixture(c)
			cmd := atlas.NewCompatCommandWithPolicy("atlas", test.policy)
			var out bytes.Buffer
			cmd.SetOut(&out)
			cmd.SetErr(&out)
			cmd.SetArgs(test.args(fx))

			err := cmd.Execute()

			c.Assert(err, qt.IsNil, qt.Commentf("%s", out.String()))
		})
	}
}

// serverWideReplayNativeCommands are the native commands that replay the same
// directory, as [serverWideReplayCompatCommands] are for ptah-compat.
var serverWideReplayNativeCommands = []struct {
	name string
	args func(fx serverWideReplayFixture) []string
}{
	{
		name: "migrations validate",
		args: func(fx serverWideReplayFixture) []string {
			return []string{"migrations", "validate", "--migrations-dir", fx.dir, "--dir-format", "atlas", "--dev-url", fx.devURL}
		},
	},
	{
		name: "migrations lint",
		args: func(fx serverWideReplayFixture) []string {
			return []string{"migrations", "lint", "--migrations-dir", fx.dir, "--dir-format", "atlas", "--dev-url", fx.devURL}
		},
	},
	{
		name: "migrations generate",
		args: func(fx serverWideReplayFixture) []string {
			return []string{
				"migrations", "generate", "--replay",
				"--migrations-dir", fx.dir, "--dir-format", "atlas",
				"--schema-file", fx.schema, "--dev-url", fx.devURL,
			}
		},
	},
	{
		name: "schema inspect",
		args: func(fx serverWideReplayFixture) []string {
			return []string{"schema", "inspect", "--migrations-dir", fx.dir, "--dev-url", fx.devURL}
		},
	},
	{
		name: "schema diff",
		args: func(fx serverWideReplayFixture) []string {
			return []string{
				"schema", "diff", "--from", "file://" + fx.dir,
				"--to", "file://" + fx.schema, "--dev-url", fx.devURL,
			}
		},
	},
	{
		name: "schema apply",
		args: func(fx serverWideReplayFixture) []string {
			return []string{
				"schema", "apply", "--db-url", fx.targetURL, "--to", "file://" + fx.dir,
				"--dev-url", fx.devURL, "--dry-run",
			}
		},
	},
}

// TestDevReplayOnADeclaredServerRunsServerWideStatementsNative is the same for
// the native commands.
func TestDevReplayOnADeclaredServerRunsServerWideStatementsNative(t *testing.T) {
	for _, test := range serverWideReplayNativeCommands {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			fx := newDeclaredReplayFixture(c)

			runPtahNative(c, test.args(fx)...)
		})
	}
}
