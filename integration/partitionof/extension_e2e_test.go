//go:build integration

package partitionof_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

func TestExtensionOrderE2E(t *testing.T) {
	c := qt.New(t)
	dev := newScratch(c, dbtarget.PostgreSQL)
	dir := t.TempDir()
	const source = "CREATE EXTENSION earthdistance; CREATE EXTENSION cube;"
	out, err := ptah("migrations", "generate", "--schema-file", writeSchema(c, source), "--db-url", dev.url, "--migrations-dir", dir, "--name", "install")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	out, err = ptah("migrations", "up", "--db-url", dev.url, "--migrations-dir", dir)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	const installed = `SELECT count(*) FROM pg_extension WHERE extname IN ('cube','earthdistance')`
	c.Assert(dev.count(c, installed), qt.Equals, 2)
	out, err = ptah("migrations", "down", "--db-url", dev.url, "--migrations-dir", dir, "--target", "0", "--confirm")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(dev.count(c, installed), qt.Equals, 0)
	dev.exec(c, "CREATE EXTENSION cube; CREATE EXTENSION earthdistance;")
	dev.apply(c, "CREATE TABLE empty(id int PRIMARY KEY);")
	c.Assert(dev.count(c, installed), qt.Equals, 0)
}

func TestExtensionUsedByDeclarationsE2E(t *testing.T) {
	c := qt.New(t)
	dev := newScratch(c, dbtarget.PostgreSQL)
	dev.exec(c, `CREATE EXTENSION citext; CREATE EXTENSION pg_trgm; CREATE EXTENSION "uuid-ossp"; CREATE EXTENSION cube;`)
	const source = `CREATE DOMAIN email AS citext;
        CREATE TABLE contacts(id uuid PRIMARY KEY DEFAULT uuid_generate_v4(), address email, name text);
        CREATE INDEX ix_contacts ON contacts USING gin (name gin_trgm_ops);`
	dev.apply(c, source)
	c.Assert(dev.count(c, `SELECT count(*) FROM pg_extension WHERE extname IN ('citext','pg_trgm','uuid-ossp')`), qt.Equals, 3)
	c.Assert(dev.count(c, `SELECT count(*) FROM pg_extension WHERE extname='cube'`), qt.Equals, 0)
	// citext installs max and min aggregates. Drift reports them as
	// unmodeled, so its successful message differs from a bare table's.
	path := writeSchema(c, source)
	plan, err := ptah("schema", "plan", "--db-url", dev.url, "--schema-file", path, "--dry-run")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", plan))
	c.Assert(plan, qt.Contains, "Schema is synced")
	compared, err := ptah("schema", "compare", "--db-url", dev.url, "--schema-file", path)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", compared))
	c.Assert(compared, qt.Contains, "No schema differences detected")
	drift, err := ptah("schema", "drift", "--db-url", dev.url, "--schema-file", path)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", drift))
	c.Assert(drift, qt.Contains, "No schema drift")
}
