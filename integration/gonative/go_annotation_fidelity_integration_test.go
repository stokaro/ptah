//go:build integration

package gonative_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
)

func TestGoAnnotationsCompositeEmbeddedColumnsConvergeOnSQLiteIntegration(t *testing.T) {
	c := qt.New(t)
	nodes, docs := t.TempDir(), t.TempDir()
	url := "sqlite://" + filepath.Join(t.TempDir(), "schema.db")
	c.Assert(os.WriteFile(filepath.Join(nodes, "nodes.go"), []byte(`package nodes
//ptah:schema:table name="nodes" primary_key="id" checks="status IN ('new','done'),length(status) < 8"
type Node struct {
	//ptah:embedded
	Base
	//ptah:embedded mode="relation" prefix="x_" field="parent_id" ref="nodes(id)" on_delete="CASCADE" on_update="RESTRICT" nullable
	Parent
	//ptah:embedded mode="json"
	Meta
	//ptah:embedded mode="inline"
	*Node
}
type Base struct {
	//ptah:schema:field name="id" type="INTEGER" not_null
	ID int
	//ptah:schema:field name="status" type="TEXT" not_null
	Status string
}
type Parent struct{}
type Meta struct{}
`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(docs, "docs.go"), []byte(`package docs
//ptah:schema:table name="docs"
type Doc struct {
	//ptah:embedded
	Base
	//ptah:embedded mode="relation" prefix="x_" field="owner_id" ref="nodes(id)"
	Owner
	//ptah:embedded mode="json" prefix="p_" name="data"
	Metadata
}
type Base struct {
	//ptah:schema:field name="id" type="INTEGER" primary
	ID int
}
type Owner struct{}
type Metadata struct{}
`), 0o600), qt.IsNil)

	applied := runNativePtah(c, "schema", "apply", "--db-url", url, "--root-dir", nodes, "--root-dir", docs, "--auto-approve")
	c.Assert(applied, qt.Contains, "Schema apply completed successfully")
	checked := runNativePtah(c, "schema", "apply", "--db-url", url, "--root-dir", nodes, "--root-dir", docs, "--dry-run")
	c.Assert(checked, qt.Contains, "Schema is synced, no changes to be made")

	conn, err := dbschema.ConnectToDatabase(t.Context(), url)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { _ = conn.Close() })
	var primary int
	c.Assert(conn.QueryRow(`SELECT pk FROM pragma_table_info('nodes') WHERE name = 'id'`).Scan(&primary), qt.IsNil)
	c.Check(primary, qt.Equals, 1)
	var relationColumn, onDelete, onUpdate string
	var foreignKeys int
	c.Assert(conn.QueryRow(`SELECT COUNT(*), "from", on_delete, on_update FROM pragma_foreign_key_list('nodes')`).Scan(
		&foreignKeys, &relationColumn, &onDelete, &onUpdate), qt.IsNil)
	c.Check(foreignKeys, qt.Equals, 1)
	c.Check(relationColumn, qt.Equals, "x_parent_id")
	c.Check(onDelete, qt.Equals, "CASCADE")
	c.Check(onUpdate, qt.Equals, "RESTRICT")
}
