//go:build integration

package integration_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/url"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/servercode"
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

// sqlServerAppLogin creates a login, drops it when the test ends, and makes it
// a user of the database at admin whose default schema is app, a schema it
// creates, and an owner of that database. It returns the URL of the database
// as that login.
func sqlServerAppLogin(c *qt.C, admin string) string {
	c.Helper()
	suffix := make([]byte, 6)
	_, err := rand.Read(suffix)
	c.Assert(err, qt.IsNil)
	login, password := "ptah_app_"+hex.EncodeToString(suffix), "Pw_"+hex.EncodeToString(suffix)+"_x9!"
	server := connectDevDialect(c, admin)
	_, err = server.ExecContext(c.Context(), "CREATE LOGIN "+login+" WITH PASSWORD = '"+password+"', CHECK_POLICY = OFF")
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		// SQL Server can keep a closed connection's session while it rolls
		// back. End any remaining sessions and wait for them before dropping
		// the login. A session that already ended answers 6106 to KILL.
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := server.ExecContext(ctx, "DECLARE @kill nvarchar(max) = N''; "+
			"SELECT @kill += N'BEGIN TRY KILL ' + CAST(session_id AS nvarchar(10)) + N'; END TRY "+
			"BEGIN CATCH IF ERROR_NUMBER() <> 6106 THROW; END CATCH; ' FROM sys.dm_exec_sessions "+
			"WHERE login_name = N'"+login+"'; EXEC (@kill);")
		if !c.Check(err, qt.IsNil) {
			return
		}
		for {
			_, err := server.ExecContext(ctx, "DROP LOGIN "+login)
			_, code := servercode.Read(err)
			if code != 15434 {
				c.Check(err, qt.IsNil)
				return
			}
			select {
			case <-ctx.Done():
				c.Check(err, qt.IsNil)
				return
			case <-time.After(100 * time.Millisecond):
			}
		}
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
	return parsed.String()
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
	admin := sqlServerTableOf(c)
	server := connectDevDialect(c, admin)
	database := sqlServerAppLogin(c, admin)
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

// TestSchemaApplyReadsASQLServerKeyAsTheServerReadsIt_HappyPath applies SQL
// files whose key references u without a schema where the server reads it as
// a declared table: as a login whose default schema is app, app.u, which app
// holds; and as the owner of the database, whose default schema is dbo,
// dbo.U, which a case-insensitive collation, the one SQL Server installs by
// default, reads u as. The key references that table and the next plan finds
// nothing to do. Read in dbo alone, the first reference names no declared
// table, and compared by case, neither does the second, and both files are
// refused.
func TestSchemaApplyReadsASQLServerKeyAsTheServerReadsIt_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		asApp    bool
		schemas  string
		document string
		want     string
	}{
		{
			name: "in the default schema app", asApp: true, schemas: "app",
			document: "CREATE TABLE app.u (id int NOT NULL PRIMARY KEY);\n" +
				"CREATE TABLE app.t (id int NOT NULL PRIMARY KEY, a int NULL, CONSTRAINT fk_a FOREIGN KEY (a) REFERENCES u (id));\n",
			want: "fk_a -> app.u",
		},
		{
			name: "in another case", schemas: "dbo",
			document: "CREATE TABLE dbo.U (id int NOT NULL PRIMARY KEY);\n" +
				"CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, a int NULL, CONSTRAINT fk_a FOREIGN KEY (a) REFERENCES u (id));\n",
			want: "fk_a -> dbo.U",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			admin := sqlServerTableOf(c)
			server := connectDevDialect(c, admin)
			database := map[bool]string{false: admin, true: sqlServerAppLogin(c, admin)}[test.asApp]
			document := sqlServerSchemaFile(c, test.document)

			applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database,
				"--schema-file", document, "--schemas", test.schemas, "--auto-approve")
			again := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "diff", "--from", database, "--to", document,
				"--schemas", test.schemas)

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			var keys string
			c.Assert(server.QueryRowContext(c.Context(),
				"SELECT STRING_AGG(name + ' -> ' + OBJECT_SCHEMA_NAME(referenced_object_id) + '.' + OBJECT_NAME(referenced_object_id), ',') "+
					"FROM sys.foreign_keys",
			).Scan(&keys), qt.IsNil)
			c.Assert(keys, qt.Equals, test.want)
			c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
			c.Assert(again.Stdout, qt.Contains, "Schemas are synced")
		})
	}
}

// TestSchemaApplyRefusesASQLServerKeyOffTheSearchPath_FailurePath applies, as
// a login whose default schema is app, a SQL file whose key references u
// without a schema where only s1 declares u. The server reads the reference
// in app and then in dbo, and neither holds u, so the file is refused, and
// the refusal names both schemas in the order the server tries them rather
// than the offline default schema dbo alone.
func TestSchemaApplyRefusesASQLServerKeyOffTheSearchPath_FailurePath(t *testing.T) {
	c := qt.New(t)
	admin := sqlServerTableOf(c)
	database := sqlServerAppLogin(c, admin)
	document := sqlServerSchemaFile(c, "CREATE SCHEMA s1;\nGO\n"+
		"CREATE TABLE s1.u (id int NOT NULL PRIMARY KEY);\n"+
		"CREATE TABLE app.t (id int NOT NULL PRIMARY KEY, a int NULL, CONSTRAINT fk_a FOREIGN KEY (a) REFERENCES u (id));\n")

	applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database,
		"--schema-file", document, "--schemas", "app,s1", "--auto-approve")

	c.Assert(applied.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s", applied.Stdout))
	c.Assert(applied.Stderr, qt.Contains, `constraint "fk_a" references unknown table "u"; the target reads a reference without a schema `+
		"in the schemas of the session's search path, app, dbo, in that order, and the schema declares u in s1: write s1.u to name it")
}

// TestMigrationsGenerateReadsASQLServerKeyAlongTheSession_HappyPath generates,
// as a login whose default schema is app, a migration from a SQL file that
// declares dbo.u and, from app.t, references u without a schema, and runs it
// up as that login. SQL Server reads the reference in app and then in dbo,
// and app holds no u, so the key references dbo.u. Read in the default
// schema app alone, the key is refused as one to a table nothing declares.
func TestMigrationsGenerateReadsASQLServerKeyAlongTheSession_HappyPath(t *testing.T) {
	c := qt.New(t)
	admin := sqlServerTableOf(c)
	database := sqlServerAppLogin(c, admin)
	document := sqlServerSchemaFile(c, "CREATE TABLE dbo.u (id int NOT NULL PRIMARY KEY);\n"+
		"CREATE TABLE app.t (id int NOT NULL PRIMARY KEY, a int NULL, CONSTRAINT fk_a FOREIGN KEY (a) REFERENCES u (id));\n")
	dir := c.TempDir()

	generated := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "generate", "--db-url", database,
		"--schema-file", document, "--migrations-dir", dir)
	up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir)

	c.Assert(generated.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", generated.Stdout, generated.Stderr))
	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	var keys string
	c.Assert(connectDevDialect(c, admin).QueryRowContext(c.Context(),
		"SELECT STRING_AGG(name + ' -> ' + OBJECT_SCHEMA_NAME(referenced_object_id) + '.' + OBJECT_NAME(referenced_object_id), ',') "+
			"FROM sys.foreign_keys",
	).Scan(&keys), qt.IsNil)
	c.Assert(keys, qt.Equals, "fk_a -> dbo.u")
}

// TestMigrationsGenerateRefusesASQLServerKeyOffTheSessionPath_FailurePath
// generates, as a login whose default schema is app, a migration from a SQL
// file whose key references u without a schema where only s1 declares u. The
// refusal names the schemas the server tries, app and then dbo, rather than
// the offline default schema dbo.
func TestMigrationsGenerateRefusesASQLServerKeyOffTheSessionPath_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerAppLogin(c, sqlServerTableOf(c))
	document := sqlServerSchemaFile(c, "CREATE TABLE s1.u (id int NOT NULL PRIMARY KEY);\n"+
		"CREATE TABLE app.t (id int NOT NULL PRIMARY KEY, a int NULL, CONSTRAINT fk_a FOREIGN KEY (a) REFERENCES u (id));\n")

	generated := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "generate", "--db-url", database,
		"--schema-file", document, "--migrations-dir", c.TempDir())

	c.Assert(generated.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s", generated.Stdout))
	c.Assert(generated.Stderr, qt.Contains, `constraint "fk_a" references unknown table "u"; the target reads a reference without a schema `+
		"in the schemas of the session's search path, app, dbo, in that order, and the schema declares u in s1: write s1.u to name it")
}
