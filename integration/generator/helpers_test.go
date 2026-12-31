//go:build integration

package generator_test

import (
	"os"
	"regexp"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/dbtarget"
	"ptah.run/migration/generator"
)

var simpleRenderedIdentifierQuoteRE = regexp.MustCompile("[`\"]([a-z_][a-z0-9_]*)[`\"]")

// requireGeneratorDatabaseConnection opens the live server for an engine.
//
// It names the engine rather than a variable: a caller passing a spelling like
// MYSQL_URL makes a checkout configured with the canonical MYSQL_TEST_URL alone
// skip every case here while internal/dbtarget recognizes the engine as
// configured -- and a skip reads as a pass.
func requireGeneratorDatabaseConnection(
	t *testing.T,
	engine dbtarget.Engine,
) *dbschema.DatabaseConnection {
	c := qt.New(t)
	t.Helper()
	conn, err := dbschema.ConnectToDatabase(t.Context(), dbtarget.Scratch(c, engine))
	c.Assert(err, qt.IsNil)
	t.Cleanup(func() {
		c.Check(conn.Close(), qt.IsNil)
	})
	return conn
}

func legacyRenderedSQL(sql string) string {
	return simpleRenderedIdentifierQuoteRE.ReplaceAllString(sql, "$1")
}

func generateLiveMigrationSQL(
	c *qt.C,
	conn *dbschema.DatabaseConnection,
	desired *schemamodel.Database,
) (upSQL, downSQL string) {
	c.Helper()
	outputDir := c.TempDir()
	files, err := generator.GenerateMigration(c.Context(), generator.GenerateMigrationOptions{
		Runtime:       must.Must(builtin.New()),
		Generated:     desired,
		DBConn:        conn,
		MigrationName: "integration",
		OutputDir:     outputDir,
	})
	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.IsNotNil)
	c.Assert(files.Files, qt.HasLen, 1)
	up, err := os.ReadFile(files.Files[0].UpFile)
	c.Assert(err, qt.IsNil)
	down, err := os.ReadFile(files.Files[0].DownFile)
	c.Assert(err, qt.IsNil)
	return string(up), string(down)
}

func fkOrderSchema() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "PtahFKOrderAccount", Name: "ptah_fk_order_accounts"},
			{StructName: "PtahFKOrderProject", Name: "ptah_fk_order_projects"},
			{StructName: "PtahFKOrderMembership", Name: "ptah_fk_order_memberships"},
			{StructName: "PtahFKOrderTask", Name: "ptah_fk_order_tasks"},
		},
		Fields: []schemamodel.Field{
			{StructName: "PtahFKOrderAccount", Name: "id", Type: "VARCHAR(36)", Primary: true},
			{StructName: "PtahFKOrderProject", Name: "id", Type: "VARCHAR(36)", Primary: true},
			{StructName: "PtahFKOrderProject", Name: "account_id", Type: "VARCHAR(36)", Foreign: "ptah_fk_order_accounts(id)", ForeignKeyName: "fk_ptah_fk_order_projects_account"},
			{StructName: "PtahFKOrderMembership", Name: "id", Type: "VARCHAR(36)", Primary: true},
			{StructName: "PtahFKOrderMembership", Name: "account_id", Type: "VARCHAR(36)", Foreign: "ptah_fk_order_accounts(id)", ForeignKeyName: "fk_ptah_fk_order_memberships_account"},
			{StructName: "PtahFKOrderTask", Name: "id", Type: "VARCHAR(36)", Primary: true},
			{StructName: "PtahFKOrderTask", Name: "project_id", Type: "VARCHAR(36)", Foreign: "ptah_fk_order_projects(id)", ForeignKeyName: "fk_ptah_fk_order_tasks_project"},
			{StructName: "PtahFKOrderTask", Name: "membership_id", Type: "VARCHAR(36)", Foreign: "ptah_fk_order_memberships(id)", ForeignKeyName: "fk_ptah_fk_order_tasks_membership"},
		},
	}
}

func mutualFKCycleSchema() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "LeftNode", Name: "left_nodes"},
			{StructName: "RightNode", Name: "right_nodes"},
		},
		Fields: []schemamodel.Field{
			{StructName: "LeftNode", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "LeftNode", Name: "right_id", Type: "INTEGER", Foreign: "right_nodes(id)", ForeignKeyName: "fk_left_nodes_right_id"},
			{StructName: "RightNode", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "RightNode", Name: "left_id", Type: "INTEGER", Foreign: "left_nodes(id)", ForeignKeyName: "fk_right_nodes_left_id"},
		},
	}
}
