package schemamodel_test

import (
	"context"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/planner/dialects/mysql"
)

// TestMySQLMigrationGeneratesCompatibleTypes tests that the full migration generation
// produces compatible types for MySQL foreign key constraints
func TestMySQLMigrationGeneratesCompatibleTypes(t *testing.T) {
	c := qt.New(t)

	// Create a schema similar to the failing integration tests
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{
			{Name: "users", StructName: "User"},
			{Name: "articles", StructName: "Article"},
		},
		Fields: []schemamodel.Field{
			// User table with SERIAL id (AutoInc should be true for SERIAL)
			{StructName: "User", Name: "id", Type: "SERIAL", Primary: true, AutoInc: true},
			{StructName: "User", Name: "email", Type: "VARCHAR(255)"},
			// Article table with basic fields
			{StructName: "Article", Name: "id", Type: "SERIAL", Primary: true, AutoInc: true},
			{StructName: "Article", Name: "title", Type: "VARCHAR(255)"},
			// Author ID field with platform overrides (simulating embedded relation)
			{
				StructName:     "Article",
				Name:           "author_id",
				Type:           "INTEGER",
				Foreign:        "users(id)",
				ForeignKeyName: "fk_article_author_id",
				Overrides: map[string]map[string]string{
					"mysql":   {"type": "INT"},
					"mariadb": {"type": "INT"},
				},
			},
		},
		SelfReferencingForeignKeys: make(map[string][]schemamodel.SelfReferencingFK),
	}

	// Create schema diff for adding both tables
	diff := &difftypes.SchemaDiff{
		TablesAdded: difftypes.TableCreationsFor(db, identifier.ForDialect("mysql"), "users", "articles"),
	}

	// Generate migration using MySQL planner
	planner := &mysql.Planner{}
	nodes, err := planner.GenerateMigrationAST(
		context.Background(), must.Must(builtin.New()),
		diff,
	)
	c.Assert(err, qt.IsNil)

	// Render to SQL
	r, err := builtin.NewRenderer("mysql")
	c.Assert(err, qt.IsNil)
	var sqlStatements []string
	for _, node := range nodes {
		sql, err := r.Render(node)
		c.Assert(err, qt.IsNil)
		sql = legacyRenderedSQL(sql)
		sqlStatements = append(sqlStatements, sql)
	}

	// Find the CREATE TABLE users statement
	var usersCreateSQL string
	var articlesCreateSQL string
	var authorFKSQL string

	for _, sql := range sqlStatements {
		if strings.Contains(sql, "CREATE TABLE users") {
			usersCreateSQL = sql
		}
		if strings.Contains(sql, "CREATE TABLE articles") {
			articlesCreateSQL = sql
		}
		if strings.Contains(sql, "fk_article_author_id") {
			authorFKSQL = sql
		}
	}

	c.Assert(usersCreateSQL, qt.Not(qt.Equals), "")
	c.Assert(articlesCreateSQL, qt.Not(qt.Equals), "")
	c.Assert(authorFKSQL, qt.Not(qt.Equals), "")

	// Verify that users.id is created as INT AUTO_INCREMENT
	c.Assert(usersCreateSQL, qt.Contains, "id INT")
	c.Assert(usersCreateSQL, qt.Contains, "AUTO_INCREMENT")
	c.Assert(usersCreateSQL, qt.Contains, "PRIMARY KEY")

	// Verify that articles.author_id is created as INT (not INTEGER)
	c.Assert(articlesCreateSQL, qt.Contains, "author_id INT")

	// Verify that the foreign key constraint references the correct types
	c.Assert(authorFKSQL, qt.Contains, "FOREIGN KEY (author_id)")
	c.Assert(authorFKSQL, qt.Contains, "REFERENCES users(id)")

	// The key test: both should use INT type, making them compatible
	// This should prevent the "incompatible column types" error in MySQL
}
