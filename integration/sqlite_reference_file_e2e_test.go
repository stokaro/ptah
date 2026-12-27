//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/atlasurl"
)

func TestSQLiteSchemaApplyRefusesUnsafeReferenceRowsE2E(t *testing.T) {
	tests := []struct {
		name, rows, diagnostic string
	}{
		{
			name:       "second document",
			rows:       "- {code: a, zip: '01234'}\n---\n- {code: b, zip: '00100'}\n",
			diagnostic: "multiple YAML documents",
		},
		{
			name:       "unquoted postal code",
			rows:       "- {code: a, zip: 01234}\n- {code: b, zip: '00100'}\n",
			diagnostic: `row 1, column "zip": number "01234"`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := c.TempDir()
			target := atlasurl.SQLiteURLFromPath(filepath.Join(c.TempDir(), "countries.db"))
			c.Assert(os.WriteFile(filepath.Join(dir, "countries.go"), []byte(`package countries

//ptah:schema:table name="countries"
//ptah:schema:data table="countries" key="code" file="countries.yaml"
type Country struct {
	//ptah:schema:field name="code" type="TEXT" primary="true"
	Code string
	//ptah:schema:field name="zip" type="TEXT"
	Zip string
}
`), 0o600), qt.IsNil)
			rows := filepath.Join(dir, "countries.yaml")
			c.Assert(os.WriteFile(rows, []byte("- {code: a, zip: '01234'}\n- {code: b, zip: '00100'}\n"), 0o600), qt.IsNil)
			apply := []string{"schema", "apply", "--db-url", target, "--root-dir", dir, "--auto-approve"}
			seed := runPtahIn(c, apply...)
			c.Assert(seed.ExitCode, qt.Equals, 0, historyComment(seed))

			c.Assert(os.WriteFile(rows, []byte(test.rows), 0o600), qt.IsNil)
			rejected := runPtahIn(c, apply...)
			c.Assert(rejected.ExitCode, qt.Not(qt.Equals), 0, historyComment(rejected))
			c.Assert(rejected.Stderr, qt.Contains, test.diagnostic, historyComment(rejected))

			conn, err := dbschema.ConnectToDatabase(c.Context(), target)
			c.Assert(err, qt.IsNil)
			defer dbschema.CloseAndWarn(conn)
			var stored string
			query := "SELECT group_concat(code || ':' || zip, ',') FROM (SELECT * FROM countries ORDER BY code)"
			c.Assert(conn.QueryRowContext(c.Context(), query).Scan(&stored), qt.IsNil)
			c.Assert(stored, qt.Equals, "a:01234,b:00100")
		})
	}
}
