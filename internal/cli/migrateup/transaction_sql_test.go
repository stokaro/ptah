package migrateup_test

import (
	"os"
	"testing"

	qt "github.com/frankban/quicktest"
)

func TestUpTransactionSQL(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	c.Assert(os.WriteFile("ptah.yaml", []byte(`migration:
  transaction:
    after_begin: ["CREATE TABLE IF NOT EXISTS audit (id int)"]
    before_commit: ["INSERT INTO audit VALUES (1)"]
`), 0o600), qt.IsNil)
	c.Assert(os.Mkdir("migrations", 0o700), qt.IsNil)
	c.Assert(os.WriteFile("migrations/0000000001_body.up.sql", []byte("INSERT INTO audit VALUES (2);"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("migrations/0000000001_body.down.sql", []byte("DROP TABLE audit;"), 0o600), qt.IsNil)
	out, code := runUpExit(c, "--db-url", "sqlite://target.db", "--migrations-dir", "migrations", "--config", "ptah.yaml")
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", out))
}
