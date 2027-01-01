package preflight_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/preflight"
)

// dumpProgram stands for the backup program on PATH: it answers --version, and
// writes rows into the file it is given, as pg_dump and mysqldump do. It
// records the arguments of the backup.
type dumpProgram struct {
	version string
	fails   error
	runs    [][]string
}

func (p *dumpProgram) Run(_ context.Context, _ string, args, _ []string) (string, error) {
	if len(args) == 1 {
		return p.version, nil
	}
	p.runs = append(p.runs, args)
	// The file is the argument after --result-file or --file.
	path := args[1]
	if args[0] != "--result-file" {
		path = args[2]
	}
	if err := os.WriteFile(path, []byte("rows"), 0o666); err != nil { // #nosec G306 -- the mode the programs ask for
		return "", err
	}
	return "", p.fails
}

const (
	mysqlVersion   = "mysqldump  Ver 8.4.13 for Linux on x86_64 (MySQL Community Server - GPL)"
	mariadbVersion = "mysqldump  Ver 10.19 Distrib 10.6.28-MariaDB, for debian-linux-gnu (x86_64)"
)

func dumpOptions(dialect, databaseURL, dir string) preflight.Options {
	options := preflight.Options{
		Direction:     preflight.DirectionUp,
		DatabaseURL:   databaseURL,
		Dialect:       dialect,
		TargetVersion: 2,
	}
	switch dialect {
	case "postgres":
		options.PostgresDumpDir = dir
	default:
		options.MySQLDumpDir = dir
	}
	return options
}

// The backup holds every row, so its owner alone can read it, also in a
// directory that existed before the run and that others can enter.
func TestDump_TheBackupIsReadableByItsOwnerAlone(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		url     string
	}{
		{name: "pg_dump", dialect: "postgres", url: "postgres://app@db.internal/shop"},
		{name: "mysqldump", dialect: "mysql", url: "mysql://app@db.internal/shop"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := filepath.Join(c.TempDir(), "backups")
			c.Assert(os.Mkdir(dir, 0o755), qt.IsNil) // #nosec G301 -- the directory others can enter is the case

			results, err := preflight.Runner{CommandRunner: &dumpProgram{}}.Execute(c.Context(), dumpOptions(test.dialect, test.url, dir))

			c.Assert(err, qt.IsNil)
			c.Assert(results, qt.HasLen, 1)
			content, err := os.ReadFile(results[0].Artifact)
			c.Assert(err, qt.IsNil)
			c.Assert(string(content), qt.Equals, "rows")
			info, err := os.Stat(results[0].Artifact)
			c.Assert(err, qt.IsNil)
			c.Assert(info.Mode().Perm()&^ownerOnly, qt.Equals, os.FileMode(0))
		})
	}
}

// A program that fails leaves no part of a backup behind.
func TestDump_AFailedBackupIsRemoved(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()

	results, err := preflight.Runner{
		CommandRunner: &dumpProgram{fails: errors.New("exit status 2")},
	}.Execute(c.Context(), dumpOptions("mysql", "mysql://app@db.internal/shop", dir))

	c.Assert(err, qt.ErrorMatches, "up pre-flight mysqldump hook failed: exit status 2")
	c.Assert(results, qt.HasLen, 0)
	entries, err := os.ReadDir(dir)
	c.Assert(err, qt.IsNil)
	c.Assert(entries, qt.HasLen, 0)
}

// mysqldump is held to the TLS the address demands, in the options of the
// program on PATH: MySQL's and MariaDB's know different ones.
func TestMySQLDump_CarriesTheTLSOfTheAddress(t *testing.T) {
	tests := []struct {
		name    string
		version string
		query   string
		want    []string
	}{
		{
			name: "a CA bundle, MySQL", version: mysqlVersion, query: "?ssl-ca=/etc/mysql/my%20ca.pem",
			want: []string{"--set-gtid-purged=OFF", "--ssl-mode=VERIFY_IDENTITY", "--ssl-ca", "/etc/mysql/my ca.pem"},
		},
		{
			name: "a CA bundle and tls=true, MySQL", version: mysqlVersion, query: "?tls=true&ssl-ca=/ca.pem",
			want: []string{"--set-gtid-purged=OFF", "--ssl-mode=VERIFY_IDENTITY", "--ssl-ca", "/ca.pem"},
		},
		{
			name: "a CA bundle, MariaDB", version: mariadbVersion, query: "?ssl-ca=/ca.pem",
			want: []string{"--ssl", "--ssl-verify-server-cert", "--ssl-ca", "/ca.pem"},
		},
		{
			name: "client certificate, MySQL", version: mysqlVersion, query: "?ssl-ca=/ca.pem&ssl-cert=/c.pem&ssl-key=/a%20key.pem",
			want: []string{"--set-gtid-purged=OFF", "--ssl-mode=VERIFY_IDENTITY", "--ssl-ca", "/ca.pem", "--ssl-cert", "/c.pem", "--ssl-key", "/a key.pem"},
		},
		{
			name: "client certificate, MariaDB", version: mariadbVersion, query: "?ssl-ca=/ca.pem&SSL_CERT=/c.pem&ssl_key=/k.pem",
			want: []string{"--ssl", "--ssl-verify-server-cert", "--ssl-ca", "/ca.pem", "--ssl-cert", "/c.pem", "--ssl-key", "/k.pem"},
		},
		{
			name: "a CA bundle without the host name, MySQL", version: mysqlVersion, query: "?ssl-ca=/ca.pem&ssl-mode=VERIFY_CA",
			want: []string{"--set-gtid-purged=OFF", "--ssl-mode=VERIFY_CA", "--ssl-ca", "/ca.pem"},
		},
		{
			name: "client certificate without the host name, MySQL", version: mysqlVersion, query: "?ssl-ca=/ca.pem&ssl-cert=/c.pem&ssl-key=/k.pem&ssl-mode=verify-ca",
			want: []string{"--set-gtid-purged=OFF", "--ssl-mode=VERIFY_CA", "--ssl-ca", "/ca.pem", "--ssl-cert", "/c.pem", "--ssl-key", "/k.pem"},
		},
		{
			name: "every check spelled out, MySQL", version: mysqlVersion, query: "?ssl-ca=/ca.pem&ssl-mode=VERIFY_IDENTITY",
			want: []string{"--set-gtid-purged=OFF", "--ssl-mode=VERIFY_IDENTITY", "--ssl-ca", "/ca.pem"},
		},
		{
			name: "every check spelled out, MariaDB", version: mariadbVersion, query: "?ssl-ca=/ca.pem&ssl-mode=VERIFY_IDENTITY",
			want: []string{"--ssl", "--ssl-verify-server-cert", "--ssl-ca", "/ca.pem"},
		},
		{
			name: "encryption alone, MySQL", version: mysqlVersion, query: "?tls=skip-verify",
			want: []string{"--set-gtid-purged=OFF", "--ssl-mode=REQUIRED"},
		},
		{
			name: "encryption alone by ssl-mode, MySQL", version: mysqlVersion, query: "?ssl-mode=REQUIRED",
			want: []string{"--set-gtid-purged=OFF", "--ssl-mode=REQUIRED"},
		},
		{
			name: "encryption alone with a client certificate, MySQL", version: mysqlVersion, query: "?ssl-mode=REQUIRED&ssl-cert=/c.pem&ssl-key=/k.pem",
			want: []string{"--set-gtid-purged=OFF", "--ssl-mode=REQUIRED", "--ssl-cert", "/c.pem", "--ssl-key", "/k.pem"},
		},
		{name: "no demand, MariaDB", version: mariadbVersion},
		{name: "no demand", version: mysqlVersion, query: "", want: []string{"--set-gtid-purged=OFF"}},
		{name: "TLS where the server has it", version: mysqlVersion, query: "?tls=preferred", want: []string{"--set-gtid-purged=OFF"}},
		{name: "TLS off", version: mysqlVersion, query: "?tls=false", want: []string{"--set-gtid-purged=OFF"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			program := &dumpProgram{version: test.version}

			results, err := preflight.Runner{CommandRunner: program}.Execute(c.Context(),
				dumpOptions("mysql", "mysql://app@db.internal:3307/shop"+test.query, c.TempDir()))

			c.Assert(err, qt.IsNil)
			c.Assert(results, qt.HasLen, 1)
			want := []string{"--result-file", results[0].Artifact, "--single-transaction", "--routines", "--events", "--protocol=TCP", "--host", "db.internal", "--port", "3307"}
			want = append(append(want, test.want...), "--user", "app", "shop")
			c.Assert(program.runs, qt.DeepEquals, [][]string{want})
		})
	}
}

// A demand the program cannot be held to refuses the hook before the program
// connects, and names a way to a verified backup.
func TestMySQLDump_RefusesATLSDemandItCannotCarry(t *testing.T) {
	tests := []struct {
		name    string
		version string
		query   string
		wantErr string
	}{
		{
			name: "a client pair with system roots", version: mysqlVersion, query: "?ssl-cert=/c.pem&ssl-key=/k.pem",
			wantErr: "the database URL verifies the server against the certificate authorities of the system, .*",
		},
		{
			name: "the system's authorities, MySQL", version: mysqlVersion, query: "?tls=true",
			wantErr: "the database URL verifies the server against the certificate authorities of the system, .*name the PEM file of the authorities with ssl-ca.*",
		},
		{
			name: "the system's authorities, MariaDB", version: mariadbVersion, query: "?tls=true",
			wantErr: "the database URL verifies the server against the certificate authorities of the system, .*name the PEM file of the authorities with ssl-ca.*",
		},
		{
			name: "the system's authorities by ssl-mode", version: mysqlVersion, query: "?ssl-mode=VERIFY_IDENTITY",
			wantErr: "the database URL verifies the server against the certificate authorities of the system, .*name the PEM file of the authorities with ssl-ca.*",
		},
		{
			name: "a CA bundle without the host name, MariaDB", version: mariadbVersion, query: "?ssl-ca=/ca.pem&ssl-mode=VERIFY_CA",
			wantErr: "the database URL leaves out the host name with ssl-mode=VERIFY_CA, and the mysqldump on PATH is MariaDB's, .*remove ssl-mode where the server's certificate names the host.*",
		},
		{
			name: "encryption alone, MariaDB", version: mariadbVersion, query: "?tls=skip-verify",
			wantErr: "the database URL refuses an unencrypted connection with tls=skip-verify or ssl-mode=REQUIRED, and the mysqldump on PATH is MariaDB's, .*",
		},
		{
			name: "encryption alone with a client certificate, MariaDB", version: mariadbVersion, query: "?ssl-mode=REQUIRED&ssl-cert=/c.pem&ssl-key=/k.pem",
			wantErr: "the database URL refuses an unencrypted connection with tls=skip-verify or ssl-mode=REQUIRED, and the mysqldump on PATH is MariaDB's, .*",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			program := &dumpProgram{version: test.version}
			dir := c.TempDir()

			results, err := preflight.Runner{CommandRunner: program}.Execute(c.Context(),
				dumpOptions("mysql", "mysql://app:"+"s3cr%25et%2Fp%40ss"+"@db.internal/shop"+test.query, dir))

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(err, qt.Not(qt.ErrorMatches), "(?s).*s3cr.*")
			c.Assert(results, qt.HasLen, 0)
			c.Assert(program.runs, qt.HasLen, 0)
			entries, err := os.ReadDir(dir)
			c.Assert(err, qt.IsNil)
			c.Assert(entries, qt.HasLen, 0)
		})
	}
}
