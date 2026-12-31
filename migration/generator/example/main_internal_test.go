package main

// White-box testing required: a main package publishes no import path, so run is
// reachable from inside the package only.

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasurl"
)

func writeModels(c *qt.C) string {
	c.Helper()
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "models.go"), []byte(`package models

//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="INTEGER" primary="true"
	ID int64
}
`), 0o600), qt.IsNil)
	return dir
}

// secret is the password each address below carries.
const secret = "sup3rsecret"

// TestRun_NeverShowsTheDatabaseURL gives the password in every place a database
// address can hold one. No server listens on port 1, so each run fails after
// the program has printed what it is about to do.
func TestRun_NeverShowsTheDatabaseURL(t *testing.T) {
	tests := []struct{ name, url string }{
		{name: "user information", url: "postgres://u:" + secret + "@localhost:1/db"},
		{name: "a URL no parser reads", url: "postgres://u:" + secret + "%ss@localhost:1/db"},
		{name: "a driver address", url: "mysql://ptah:" + secret + "@tcp(localhost:1)/db"},
		{name: "a query parameter", url: "postgres://localhost:1/db?user=u&password=" + secret},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var out strings.Builder

			err := run(t.Context(), &out, []string{writeModels(c), test.url, t.TempDir()})

			c.Assert(err, qt.IsNotNil)
			c.Assert(err.Error(), qt.Not(qt.Contains), secret)
			c.Assert(out.String(), qt.Contains, "Generating migration...")
			c.Assert(out.String(), qt.Not(qt.Contains), secret)
		})
	}
}

// TestRun_SuggestsCommandsThatReadTheURLFromTheEnvironment runs to the end, so
// the commands a reader copies are part of the output.
func TestRun_SuggestsCommandsThatReadTheURLFromTheEnvironment(t *testing.T) {
	c := qt.New(t)
	url := atlasurl.SQLiteURLFromPath(filepath.Join(t.TempDir(), "app.db"))
	outputDir := t.TempDir()
	var out strings.Builder

	err := run(t.Context(), &out, []string{writeModels(c), url, outputDir, "add_users"})

	c.Assert(err, qt.IsNil)
	c.Assert(out.String(), qt.Contains, `ptah migrations up --db-url "$DATABASE_URL" --migrations-dir `+outputDir+"\n")
	c.Assert(out.String(), qt.Contains, `ptah migrations down --db-url "$DATABASE_URL" --migrations-dir `+outputDir+" --target <previous_version>\n")
	c.Assert(out.String(), qt.Not(qt.Contains), url)
}

func TestRun_AnswersMissingArgumentsWithTheUsage(t *testing.T) {
	c := qt.New(t)
	var out strings.Builder

	err := run(t.Context(), &out, []string{"./entities"})

	c.Assert(err, qt.ErrorIs, errUsage)
	c.Assert(out.String(), qt.Contains, "Usage: go run main.go")
}
