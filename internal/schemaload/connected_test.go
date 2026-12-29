package schemaload_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/schemaload"
)

func TestLoadUsesConnectedNameFolding(t *testing.T) {
	t.Parallel()
	c := qt.New(t)
	path := filepath.Join(t.TempDir(), "shop.sql")
	const sql = `CREATE TABLE shop.t (id INT PRIMARY KEY, n INT);
CREATE TRIGGER Shop.tr BEFORE INSERT ON shop.t FOR EACH ROW SET NEW.n = 1;`
	c.Assert(os.WriteFile(path, []byte(sql), 0o600), qt.IsNil)
	opts := schemaload.Options{Owners: builtintest.Runtime(), SchemaFiles: []string{path}, Dialect: "mysql"}
	_, err := schemaload.Load(opts)
	c.Assert(err, qt.ErrorMatches, "(?s).*no connection.*")
	db, err := schemaload.Load(opts.ForServer(catalog.ServerInfo{Dialect: "mysql", NameFolding: catalog.NameFoldingFolds}))
	c.Assert(err, qt.IsNil)
	c.Assert(db.Triggers, qt.HasLen, 1)
}
