//go:build integration

package integration_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/url"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestSchemaApplyReadsAPostgresKeyAlongTheSearchPath_HappyPath applies,
// through a URL whose search_path is s2, public, a SQL file that declares
// public.u and, from s2.t, references u without a schema. PostgreSQL reads
// the reference along the search path, and s2 holds no u, so the key
// references public.u, and the next plan finds nothing to do. Keyed in the
// default schema s2 alone, the declared key reads as one to s2.u, and every
// later plan drops the key and adds it again.
func TestSchemaApplyReadsAPostgresKeyAlongTheSearchPath_HappyPath(t *testing.T) {
	c := qt.New(t)
	admin := postgresScratchDevURL(c, "ptah_search_path_reference")
	_, err := connectDevDialect(c, admin).ExecContext(c.Context(), "CREATE SCHEMA s2")
	c.Assert(err, qt.IsNil)
	parsed, err := url.Parse(admin)
	c.Assert(err, qt.IsNil)
	query := parsed.Query()
	query.Set("search_path", "s2,public")
	parsed.RawQuery = query.Encode()
	database := parsed.String()
	document := postgresSchemaFile(c, "CREATE TABLE public.u (id int PRIMARY KEY);\n"+
		"CREATE TABLE s2.t (id int PRIMARY KEY, u_id int REFERENCES u (id));\n")

	applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database,
		"--schema-file", document, "--schemas", "public,s2", "--auto-approve")
	again := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "diff", "--from", database, "--to", document,
		"--schemas", "public,s2")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(postgresForeignKeyTargets(c, admin), qt.Equals, "t_u_id_fkey -> public.u")
	c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
	c.Assert(again.Stdout, qt.Contains, "Schemas are synced")
}

// TestSchemaApplyReadsASQLServerKeyAlongTheDefaultSchemaAndDbo_HappyPath
// applies, as a login whose default schema is app, a SQL file that declares
// dbo.u and s1.u and, from s1.t2, references u without a schema. SQL Server
// reads the reference in app and then in dbo, and app holds no u, so the key
// references dbo.u, and the next plan finds nothing to do. Keyed in app
// alone, the declared key reads as one to app.u, and every later plan drops
// the key and adds it again.
func TestSchemaApplyReadsASQLServerKeyAlongTheDefaultSchemaAndDbo_HappyPath(t *testing.T) {
	c := qt.New(t)
	suffix := make([]byte, 6)
	_, err := rand.Read(suffix)
	c.Assert(err, qt.IsNil)
	login, password := "ptah_app_"+hex.EncodeToString(suffix), "Pw_"+hex.EncodeToString(suffix)+"_x9!"
	admin := sqlServerTableOf(c)
	server := connectDevDialect(c, admin)
	_, err = server.ExecContext(c.Context(), "CREATE LOGIN "+login+" WITH PASSWORD = '"+password+"', CHECK_POLICY = OFF")
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		_, err := server.ExecContext(context.Background(), "DROP LOGIN "+login)
		c.Check(err, qt.IsNil)
	})
	for _, statement := range []string{
		"CREATE SCHEMA app",
		"CREATE USER " + login + " FOR LOGIN " + login + " WITH DEFAULT_SCHEMA = app",
		"ALTER ROLE db_owner ADD MEMBER " + login,
	} {
		_, err := server.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	parsed, err := url.Parse(admin)
	c.Assert(err, qt.IsNil)
	parsed.User = url.UserPassword(login, password)
	database := parsed.String()
	document := sqlServerSchemaFile(c, "CREATE SCHEMA s1;\nGO\n"+
		"CREATE TABLE dbo.u (id int NOT NULL PRIMARY KEY);\n"+
		"CREATE TABLE s1.u (id int NOT NULL PRIMARY KEY);\n"+
		"CREATE TABLE s1.t2 (id int NOT NULL PRIMARY KEY, a int NULL, CONSTRAINT fk_a FOREIGN KEY (a) REFERENCES u (id));\n")

	applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database,
		"--schema-file", document, "--schemas", "dbo,s1", "--auto-approve")
	again := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "diff", "--from", database, "--to", document,
		"--schemas", "dbo,s1")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	var keys string
	c.Assert(server.QueryRowContext(c.Context(),
		"SELECT STRING_AGG(name + ' -> ' + OBJECT_SCHEMA_NAME(referenced_object_id) + '.' + OBJECT_NAME(referenced_object_id), ',') "+
			"FROM sys.foreign_keys",
	).Scan(&keys), qt.IsNil)
	c.Assert(keys, qt.Equals, "fk_a -> dbo.u")
	c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
	c.Assert(again.Stdout, qt.Contains, "Schemas are synced")
}
