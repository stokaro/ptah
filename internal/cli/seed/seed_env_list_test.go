package seed_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/cli/root"
	"ptah.run/internal/envbool/envbooltest"
)

// seedProject is a SQLite database holding the tables users and orders, and a
// seeds directory with one seed for prod and one for dev.
func seedProject(c *qt.C) (dbURL, seeds string) {
	c.Helper()
	dir := c.TempDir()
	dbURL = atlasurl.SQLiteURLFromPath(filepath.Join(dir, "target.db"))
	conn, err := dbschema.ConnectToDatabase(c.Context(), dbURL)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	_, err = conn.ExecContext(c.Context(), "CREATE TABLE users (id INTEGER PRIMARY KEY); CREATE TABLE orders (id INTEGER PRIMARY KEY);")
	c.Assert(err, qt.IsNil)
	seeds = filepath.Join(dir, "seeds")
	c.Assert(os.MkdirAll(seeds, 0o750), qt.IsNil)
	for name, body := range map[string]string{
		"001_u.prod.sql": "INSERT INTO users VALUES (1);\n",
		"002_u.dev.sql":  "INSERT INTO users VALUES (2);\n",
	} {
		c.Assert(os.WriteFile(filepath.Join(seeds, name), []byte(body), 0o600), qt.IsNil)
	}
	return dbURL, seeds
}

func seededUsers(c *qt.C, dbURL string) int {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), dbURL)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	var count int
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT count(*) FROM users").Scan(&count), qt.IsNil)
	return count
}

// A variable that lists several protected environments or tables protects each
// of them. Read as one name, neither fenced anything (stokaro/ptah#8405).
func TestSeedRefusesEveryEntryOfAProtectedList_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		variable string
		value    string
		env      string
		wantErr  string
	}{
		{
			name:     "environments",
			variable: "PTAH_PROTECTED_ENV",
			value:    "prod,staging",
			env:      "prod",
			wantErr:  `refusing to seed protected environment "prod" without --allow-prod`,
		},
		{
			name:     "tables",
			variable: "PTAH_PROTECTED_TABLE",
			value:    "users,orders",
			env:      "dev",
			wantErr:  `.*refusing to seed target database because protected tables exist: orders, users.*`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			envbooltest.Unset("PTAH_ALLOW_PROD")(t)
			t.Setenv(tt.variable, tt.value)
			dbURL, seeds := seedProject(c)
			cmd := root.NewRootCommand()
			cmd.SetArgs([]string{"seed", "--db-url", dbURL, "--seeds-dir", seeds, "--env", tt.env})

			err := cmd.Execute()

			c.Assert(err, qt.ErrorMatches, tt.wantErr)
			c.Assert(seededUsers(c, dbURL), qt.Equals, 0)
		})
	}
}

// The control: with nothing protected, the dev seed runs.
func TestSeedWithoutAProtectedListRuns_HappyPath(t *testing.T) {
	c := qt.New(t)
	envbooltest.Unset("PTAH_PROTECTED_TABLE")(t)
	envbooltest.Unset("PTAH_PROTECTED_ENV")(t)
	dbURL, seeds := seedProject(c)
	cmd := root.NewRootCommand()
	cmd.SetArgs([]string{"seed", "--db-url", dbURL, "--seeds-dir", seeds, "--env", "dev"})

	err := cmd.Execute()

	c.Assert(err, qt.IsNil)
	c.Assert(seededUsers(c, dbURL), qt.Equals, 1)
}

func TestSeedAdditionalEnvironmentPreservesDefaults_FailurePath(t *testing.T) {
	for _, tt := range []struct {
		name, env string
		flags     []string
	}{
		{"flag", "prod", []string{"--protected-env", "staging"}},
		{"environment", "production", nil},
		{"extra", "staging", nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			envbooltest.Unset("PTAH_ALLOW_PROD")(t)
			t.Setenv("PTAH_PROTECTED_ENV", "staging")
			dbURL, seeds := seedProject(c)
			cmd := root.NewRootCommand()
			cmd.SetArgs(append([]string{"seed", "--db-url", dbURL, "--seeds-dir", seeds, "--env", tt.env}, tt.flags...))
			err := cmd.Execute()
			c.Assert(err, qt.ErrorMatches, `refusing to seed protected environment "`+tt.env+`" without --allow-prod`)
			c.Assert(seededUsers(c, dbURL), qt.Equals, 0)
		})
	}
}
