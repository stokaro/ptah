//go:build integration && !windows

package integration_test

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/preflight"
)

// installMySQLDump puts a mysqldump on PATH that runs the program of the
// MySQL image. The program runs in a container on the network of the container
// runtime's host, so it reaches the server at the address the URL names and
// verifies the certificate against that address. The bundles are copied into
// the container under the paths the URLs name, and the backup is written back
// into the file the hook created.
func installMySQLDump(c *qt.C, server *tlsMySQL) {
	c.Helper()
	dir := c.TempDir()
	container := "ptah-dump-client-" + filepath.Base(filepath.Dir(dir)) + fmt.Sprint(os.Getpid())
	docker(c, "run", "--detach", "--name", container, "--network", "host", "--entrypoint", "sleep", "mysql:26.10", "1800")
	c.Cleanup(func() { docker(c, "rm", "--force", "--volumes", container) })
	bundles := filepath.Dir(server.bundle)
	docker(c, "exec", container, "mkdir", "-p", filepath.Dir(bundles))
	docker(c, "cp", bundles, container+":"+bundles)
	docker(c, "exec", "--user", "0", container, "chmod", "-R", "a+rX", bundles)

	script := fmt.Sprintf(`#!/bin/sh
if [ "$1" != --result-file ]; then exec docker exec %[1]s mysqldump "$@"; fi
backup=$2
shift 2
docker exec --env MYSQL_PWD %[1]s mysqldump --no-tablespaces "$@" > "$backup"
`, container)
	program := filepath.Join(dir, "mysqldump")
	c.Assert(os.WriteFile(program, []byte(script), 0o600), qt.IsNil)
	c.Assert(os.Chmod(program, 0o700), qt.IsNil) // #nosec G302 -- the program has to be executable
	c.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

func docker(c *qt.C, args ...string) {
	c.Helper()
	// #nosec G204 -- docker is invoked with an argument list, never a shell.
	out, err := exec.Command("docker", args...).CombinedOutput()
	c.Assert(err, qt.IsNil, qt.Commentf("docker %v: %s", args, out))
}

func mysqlDumpHook(databaseURL, dir string) preflight.Options {
	return preflight.Options{
		Direction: preflight.DirectionUp, DatabaseURL: databaseURL, Dialect: "mysql", TargetVersion: 1, MySQLDumpDir: dir,
	}
}

// TestMySQLDumpHookE2E_TheBackupComesFromAVerifiedServer writes a backup with
// the real mysqldump from a server the CA bundle of the URL vouches for.
func TestMySQLDumpHookE2E_TheBackupComesFromAVerifiedServer(t *testing.T) {
	c := qt.New(t)
	server := startTLSMySQL(c)
	installMySQLDump(c, server)
	for _, statement := range []string{
		"GRANT SHOW_ROUTINE ON *.* TO '" + tlsMySQLUser + "'@'%'",
		"CREATE PROCEDURE ptah_tls.backup_probe() SELECT 1",
		"CREATE FUNCTION ptah_tls.backup_value() RETURNS INT DETERMINISTIC RETURN 1",
		"CREATE EVENT ptah_tls.backup_event ON SCHEDULE EVERY 1 DAY DISABLE DO SELECT 1",
	} {
		_, err := server.admin.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	tests := []struct {
		name  string
		query string
	}{
		{name: "a CA bundle", query: caQuery(server.bundle)},
		{name: "encryption alone", query: "tls=skip-verify"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			results, err := preflight.Runner{}.Execute(c.Context(), mysqlDumpHook(server.url(server.host, test.query), c.TempDir()))

			c.Assert(err, qt.IsNil)
			c.Assert(results, qt.HasLen, 1)
			backup, err := os.ReadFile(results[0].Artifact)
			c.Assert(err, qt.IsNil)
			c.Assert(string(backup), qt.Contains, "CREATE TABLE `tls_probe`")
			c.Assert(string(backup), qt.Contains, "PROCEDURE `backup_probe`(")
			c.Assert(string(backup), qt.Contains, "FUNCTION `backup_value`(")
			c.Assert(string(backup), qt.Contains, "EVENT `backup_event` ON SCHEDULE")
			c.Assert(string(backup), qt.Not(qt.Contains), "SET @@GLOBAL.GTID_PURGED")
			info, err := os.Stat(results[0].Artifact)
			c.Assert(err, qt.IsNil)
			c.Assert(info.Mode().Perm(), qt.Equals, os.FileMode(0o600))
		})
	}
}

// TestMySQLDumpHookE2E_TheHostNameIsLeftOut writes a backup from a server whose
// certificate names another host, where the URL leaves the host name out.
func TestMySQLDumpHookE2E_TheHostNameIsLeftOut(t *testing.T) {
	c := qt.New(t)
	server := startTLSMySQL(c)
	installMySQLDump(c, server)
	server.present(c, "another-host", "elsewhere.example")
	_, err := server.admin.ExecContext(c.Context(), "GRANT SHOW_ROUTINE ON *.* TO '"+tlsMySQLUser+"'@'%'")
	c.Assert(err, qt.IsNil)

	t.Run("the signing authority", func(t *testing.T) {
		c := qt.New(t)

		results, err := preflight.Runner{}.Execute(c.Context(), mysqlDumpHook(server.url(server.host, verifyCA(server.bundle)), c.TempDir()))

		c.Assert(err, qt.IsNil)
		c.Assert(results, qt.HasLen, 1)
		backup, err := os.ReadFile(results[0].Artifact)
		c.Assert(err, qt.IsNil)
		c.Assert(string(backup), qt.Contains, "CREATE TABLE `tls_probe`")
	})

	t.Run("an unrelated authority", func(t *testing.T) {
		c := qt.New(t)
		dir := c.TempDir()

		_, err := preflight.Runner{}.Execute(c.Context(), mysqlDumpHook(server.url(server.host, verifyCA(server.unrelated)), dir))

		c.Assert(err, qt.ErrorMatches, `(?s)up pre-flight mysqldump hook failed: .*certificate verify failed.*`)
		entries, err := os.ReadDir(dir)
		c.Assert(err, qt.IsNil)
		c.Assert(entries, qt.HasLen, 0)
	})
}

// TestMySQLDumpHookE2E_TheProgramPresentsTheClientCertificate writes a backup
// through an account that needs a client certificate, where the URL verifies
// nothing about the server.
func TestMySQLDumpHookE2E_TheProgramPresentsTheClientCertificate(t *testing.T) {
	c := qt.New(t)
	server := startTLSMySQL(c)
	// The program's container gets a copy of this directory.
	pair := server.requireClientCertificate(c, filepath.Dir(server.bundle))
	installMySQLDump(c, server)
	_, err := server.admin.ExecContext(c.Context(), "GRANT SHOW_ROUTINE ON *.* TO '"+tlsMySQLUser+"'@'%'")
	c.Assert(err, qt.IsNil)

	results, err := preflight.Runner{}.Execute(c.Context(),
		mysqlDumpHook(server.url(server.host, "ssl-mode=REQUIRED&"+pair), c.TempDir()))

	c.Assert(err, qt.IsNil)
	c.Assert(results, qt.HasLen, 1)
	backup, err := os.ReadFile(results[0].Artifact)
	c.Assert(err, qt.IsNil)
	c.Assert(string(backup), qt.Contains, "CREATE TABLE `tls_probe`")
}

// TestMySQLDumpHookE2E_AnUnverifiedServerGetsNoBackup presents the hook with a
// certificate the bundle did not sign, and then with one for another host.
// mysqldump refuses both, and no file stays.
func TestMySQLDumpHookE2E_AnUnverifiedServerGetsNoBackup(t *testing.T) {
	c := qt.New(t)
	server := startTLSMySQL(c)
	installMySQLDump(c, server)

	t.Run("an unrelated authority", func(t *testing.T) {
		c := qt.New(t)
		dir := c.TempDir()

		_, err := preflight.Runner{}.Execute(c.Context(), mysqlDumpHook(server.url(server.host, caQuery(server.unrelated)), dir))

		c.Assert(err, qt.ErrorMatches, `(?s)up pre-flight mysqldump hook failed: .*certificate verify failed.*`)
		c.Assert(err, qt.Not(qt.ErrorMatches), `(?s).*`+tlsMySQLPassword+`.*`)
		entries, err := os.ReadDir(dir)
		c.Assert(err, qt.IsNil)
		c.Assert(entries, qt.HasLen, 0)
	})

	t.Run("a certificate of another host", func(t *testing.T) {
		c := qt.New(t)
		dir := c.TempDir()
		server.present(c, "elsewhere", "elsewhere.example")

		_, err := preflight.Runner{}.Execute(c.Context(), mysqlDumpHook(server.url(server.host, caQuery(server.bundle)), dir))

		c.Assert(err, qt.ErrorMatches, `(?s)up pre-flight mysqldump hook failed: .*certificate verify failed.*`)
		entries, err := os.ReadDir(dir)
		c.Assert(err, qt.IsNil)
		c.Assert(entries, qt.HasLen, 0)
	})
}
