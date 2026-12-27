package mysql_test

import (
	"context"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/planner/dialects/mysql"
)

func TestPlanner_GenerateMigrationAST_EnumsAdded(t *testing.T) {
	tests := []struct {
		name     string
		diff     *difftypes.SchemaDiff
		desired  *schemamodel.Database
		expected func(nodes []ast.Node) bool
	}{
		{
			name: "enum added generates warning comment",
			diff: &difftypes.SchemaDiff{
				EnumsAdded: difftypes.EnumChanges{{Name: "user_status", Values: []string{"active", "inactive"}}},
			},
			desired: &schemamodel.Database{
				Enums: []schemamodel.Enum{
					{Name: "user_status", Values: []string{"active", "inactive"}},
				},
			},
			expected: func(nodes []ast.Node) bool {
				if len(nodes) != 1 {
					return false
				}
				commentNode, ok := nodes[0].(*ast.CommentNode)
				if !ok {
					return false
				}
				return commentNode.Text != ""
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			planner := mysql.New()
			nodes, err := planner.GenerateMigrationAST(
				context.Background(), must.Must(builtin.New()),
				withDeclaredTables(tt.diff, tt.desired),
			)
			c.Assert(err, qt.IsNil)

			c.Assert(tt.expected(nodes), qt.IsTrue)
		})
	}
}

func TestPlanner_GenerateMigrationAST_EnumsModified(t *testing.T) {
	tests := []struct {
		name     string
		diff     *difftypes.SchemaDiff
		desired  *schemamodel.Database
		expected func(nodes []ast.Node) bool
	}{
		{
			name: "enum modification generates warning comments",
			diff: &difftypes.SchemaDiff{
				EnumsModified: []difftypes.EnumDiff{
					{
						EnumName:      "user_status",
						ValuesAdded:   []string{"suspended"},
						ValuesRemoved: []string{"deprecated"},
					},
				},
			},
			desired: &schemamodel.Database{},
			expected: func(nodes []ast.Node) bool {
				if len(nodes) != 2 {
					return false
				}
				// Both should be warning comments for MySQL enum limitations
				comment1, ok := nodes[0].(*ast.CommentNode)
				if !ok {
					return false
				}
				comment2, ok := nodes[1].(*ast.CommentNode)
				if !ok {
					return false
				}
				return comment1.Text != "" && comment2.Text != ""
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			planner := mysql.New()
			nodes, err := planner.GenerateMigrationAST(
				context.Background(), must.Must(builtin.New()),
				withDeclaredTables(tt.diff, tt.desired),
			)
			c.Assert(err, qt.IsNil)

			c.Assert(tt.expected(nodes), qt.IsTrue)
		})
	}
}

func TestPlanner_GenerateMigrationAST_TablesAdded(t *testing.T) {
	tests := []struct {
		name     string
		diff     *difftypes.SchemaDiff
		desired  *schemamodel.Database
		expected func(nodes []ast.Node) bool

		// tablesAdded names the tables the diff creates. The creations are
		// assembled from the row's own desired schema in the loop below,
		// because a row cannot reference its own other field
		// (stokaro/ptah#2315).
		tablesAdded []string
	}{
		{
			name:        "single table added",
			tablesAdded: []string{"users"},
			diff:        &difftypes.SchemaDiff{},
			desired: &schemamodel.Database{
				Tables: []schemamodel.Table{
					{Name: "users", StructName: "User"},
				},
				Fields: []schemamodel.Field{
					{Name: "id", Type: "INT", StructName: "User", Primary: true, AutoInc: true},
					{Name: "email", Type: "VARCHAR(255)", StructName: "User", Nullable: false},
				},
			},
			expected: func(nodes []ast.Node) bool {
				if len(nodes) != 1 {
					return false
				}
				tableNode, ok := nodes[0].(*ast.CreateTableNode)
				if !ok {
					return false
				}
				return tableNode.Name == "users" && len(tableNode.Columns) == 2
			},
		},
		{
			name:        "composite primary key is created with new table",
			tablesAdded: []string{"memberships"},
			diff:        &difftypes.SchemaDiff{},
			desired: &schemamodel.Database{
				Tables: []schemamodel.Table{{
					Name:       "memberships",
					StructName: "Membership",
					PrimaryKey: []string{"org_id", "user_id"},
				}},
				Fields: []schemamodel.Field{
					{Name: "org_id", Type: "INT", StructName: "Membership", Nullable: false},
					{Name: "user_id", Type: "INT", StructName: "Membership", Nullable: false},
					{Name: "role", Type: "TEXT", StructName: "Membership", Nullable: false},
				},
			},
			expected: func(nodes []ast.Node) bool {
				sql, err := builtin.RenderSQL("mysql", nodes...)
				if err != nil {
					return false
				}
				sql = legacyRenderedSQL(sql)
				return strings.Contains(sql, "PRIMARY KEY (org_id, user_id)")
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			tt.diff.TablesAdded = difftypes.TableCreationsFor(tt.desired, identifier.ForDialect("mysql"), tt.tablesAdded...)

			planner := mysql.New()
			nodes, err := planner.GenerateMigrationAST(
				context.Background(), must.Must(builtin.New()),
				withDeclaredTables(tt.diff, tt.desired),
			)
			c.Assert(err, qt.IsNil)

			c.Assert(tt.expected(nodes), qt.IsTrue)
		})
	}
}

func TestPlanner_GenerateMigrationAST_TablesModified(t *testing.T) {
	tests := []struct {
		name     string
		diff     *difftypes.SchemaDiff
		desired  *schemamodel.Database
		expected func(nodes []ast.Node) bool
	}{
		{
			name: "table with columns added",
			diff: &difftypes.SchemaDiff{
				TablesModified: []difftypes.TableDiff{
					{
						TableName:    "users",
						ColumnsAdded: difftypes.ColumnChanges{{Name: "created_at", Type: "TIMESTAMP", StructName: "User", Nullable: false}},
					},
				},
			},
			desired: &schemamodel.Database{
				Tables: []schemamodel.Table{
					{Name: "users", StructName: "User"},
				},
				Fields: []schemamodel.Field{
					{Name: "created_at", Type: "TIMESTAMP", StructName: "User", Nullable: false},
				},
			},
			expected: func(nodes []ast.Node) bool {
				if len(nodes) != 2 {
					return false
				}

				// First should be comment
				_, ok := nodes[0].(*ast.CommentNode)
				if !ok {
					return false
				}

				// Second should be ALTER TABLE
				alterNode, ok := nodes[1].(*ast.AlterTableNode)
				if !ok {
					return false
				}

				return alterNode.Name == "users" && len(alterNode.Operations) == 1
			},
		},
		{
			name: "column with foreign key added",
			diff: &difftypes.SchemaDiff{
				TablesModified: []difftypes.TableDiff{
					{
						TableName: "posts",
						ColumnsAdded: difftypes.ColumnChanges{{
							Name:           "user_id",
							Type:           "INTEGER",
							StructName:     "Post",
							Nullable:       false,
							Foreign:        "users(id)",
							ForeignKeyName: "fk_posts_user",
						}},
					},
				},
			},
			desired: &schemamodel.Database{
				Tables: []schemamodel.Table{
					{Name: "posts", StructName: "Post"},
				},
				Fields: []schemamodel.Field{
					{
						Name:           "user_id",
						Type:           "INTEGER",
						StructName:     "Post",
						Nullable:       false,
						Foreign:        "users(id)",
						ForeignKeyName: "fk_posts_user",
					},
				},
			},
			expected: func(nodes []ast.Node) bool {
				if len(nodes) != 3 {
					return false
				}

				// First should be comment
				_, ok := nodes[0].(*ast.CommentNode)
				if !ok {
					return false
				}

				// The column is added in its own ALTER TABLE statement.
				alterNode, ok := nodes[1].(*ast.AlterTableNode)
				foreignKey, foreignAlter := nodes[2].(*ast.AlterTableNode)
				if !ok || !foreignAlter {
					return false
				}

				if alterNode.Name != "posts" || len(alterNode.Operations) != 1 || foreignKey.Name != "posts" || len(foreignKey.Operations) != 1 {
					return false
				}

				// First operation should be ADD COLUMN
				addColOp, ok := alterNode.Operations[0].(*ast.AddColumnOperation)
				if !ok {
					return false
				}
				if addColOp.Column.Name != "user_id" {
					return false
				}

				// The foreign key waits for all referenced columns and keys.
				addConstraintOp, ok := foreignKey.Operations[0].(*ast.AddConstraintOperation)
				if !ok {
					return false
				}
				constraint := addConstraintOp.Constraint
				if constraint.Name != "fk_posts_user" ||
					constraint.Type != ast.ForeignKeyConstraint ||
					len(constraint.Columns) != 1 ||
					constraint.Columns[0] != "user_id" ||
					constraint.Reference == nil ||
					constraint.Reference.Table != "users" ||
					constraint.Reference.Column != "id" {
					return false
				}

				return true
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			planner := mysql.New()
			nodes, err := planner.GenerateMigrationAST(
				context.Background(), must.Must(builtin.New()),
				withDeclaredTables(tt.diff, tt.desired),
			)
			c.Assert(err, qt.IsNil)

			c.Assert(tt.expected(nodes), qt.IsTrue)
		})
	}
}

func TestPlanner_GenerateMigrationAST_IndexesAdded(t *testing.T) {
	tests := []struct {
		name     string
		diff     *difftypes.SchemaDiff
		desired  *schemamodel.Database
		expected func(nodes []ast.Node) bool
	}{
		{
			name: "single index added",
			diff: &difftypes.SchemaDiff{
				IndexesAdded: difftypes.IndexChanges{{
					Index:     schemamodel.Index{Name: "idx_users_email", StructName: "users", TableName: "users", Fields: []string{"email"}},
					TableName: "users",
				}},
			},
			desired: &schemamodel.Database{
				Indexes: []schemamodel.Index{
					{Name: "idx_users_email", StructName: "users", TableName: "users", Fields: []string{"email"}},
				},
			},
			expected: func(nodes []ast.Node) bool {
				if len(nodes) != 1 {
					return false
				}
				indexNode, ok := nodes[0].(*ast.IndexNode)
				if !ok {
					return false
				}
				return indexNode.Name == "idx_users_email" &&
					indexNode.Table == "users" &&
					len(indexNode.Columns) == 1
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			planner := mysql.New()
			nodes, err := planner.GenerateMigrationAST(
				context.Background(), must.Must(builtin.New()),
				withDeclaredTables(tt.diff, tt.desired),
			)
			c.Assert(err, qt.IsNil)

			c.Assert(tt.expected(nodes), qt.IsTrue)
		})
	}
}

func TestPlanner_GenerateMigrationAST_EnumsRemoved(t *testing.T) {
	tests := []struct {
		name     string
		diff     *difftypes.SchemaDiff
		desired  *schemamodel.Database
		expected func(nodes []ast.Node) bool
	}{
		{
			name: "enum removed generates warning comment",
			diff: &difftypes.SchemaDiff{
				EnumsRemoved: difftypes.EnumChanges{{Name: "old_enum"}},
			},
			desired: &schemamodel.Database{},
			expected: func(nodes []ast.Node) bool {
				if len(nodes) != 1 {
					return false
				}
				commentNode, ok := nodes[0].(*ast.CommentNode)
				if !ok {
					return false
				}
				return commentNode.Text != ""
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			planner := mysql.New()
			nodes, err := planner.GenerateMigrationAST(
				context.Background(), must.Must(builtin.New()),
				withDeclaredTables(tt.diff, tt.desired),
			)
			c.Assert(err, qt.IsNil)

			c.Assert(tt.expected(nodes), qt.IsTrue)
		})
	}
}

func TestPlanner_AddNewTables_WithEmbeddedFields(t *testing.T) {
	c := qt.New(t)

	// Test data: schema with embedded fields (simulating the walker.go processing)
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "TestTable", Name: "test_table"},
		},
		Fields: []schemamodel.Field{
			// Regular field
			{StructName: "TestTable", Name: "name", Type: "VARCHAR(255)", Nullable: false},
			// Embedded struct fields (original)
			{StructName: "TestID", Name: "id", Type: "INT", Primary: true, AutoInc: true},
			// Processed embedded field (what walker.go would generate)
			{StructName: "TestTable", Name: "id", Type: "INT", Primary: true, AutoInc: true},
		},
		EmbeddedFields: []schemamodel.EmbeddedField{
			{
				StructName:       "TestTable",
				Mode:             "inline",
				EmbeddedTypeName: "TestID",
			},
		},
	}

	diff := &difftypes.SchemaDiff{
		TablesAdded: difftypes.TableCreationsFor(desired, identifier.ForDialect("mysql"), "test_table"),
	}

	planner := mysql.New()
	result, err := planner.GenerateMigrationAST(
		context.Background(), must.Must(builtin.New()),
		withDeclaredTables(diff, desired),
	)
	c.Assert(err, qt.IsNil)

	c.Assert(result, qt.HasLen, 1)

	// Convert AST to SQL to verify content
	sql, err := builtin.RenderSQL("mysql", result[0])
	c.Assert(err, qt.IsNil)
	sql = legacyRenderedSQL(sql)

	// Verify table creation
	c.Assert(sql, qt.Contains, "CREATE TABLE test_table")

	// Verify regular field is included
	c.Assert(sql, qt.Contains, "name VARCHAR(255)")
	c.Assert(sql, qt.Contains, "NOT NULL")

	// Verify embedded field is included (this was the bug)
	c.Assert(sql, qt.Contains, "id INT")
	c.Assert(sql, qt.Contains, "AUTO_INCREMENT")
	c.Assert(sql, qt.Contains, "PRIMARY KEY")
}

// withDeclaredTables fills a fixture diff's declared-table list from the
// declaration the plan is applied against, leaving a diff that already carries
// one alone.
//
// A planner asks the list whether the table a change names is declared at all: a
// change naming `app.users` against a schema that declares `reporting.users`
// must write no DDL, because the statement would apply cleanly to a relation
// nobody declared. A comparison fills the list on every run, and restating the
// declaration beside each fixture would put the same tables in two places where
// a reader has to check they agree.
func withDeclaredTables(diff *difftypes.SchemaDiff, desired *schemamodel.Database) *difftypes.SchemaDiff {
	if diff == nil || desired == nil || len(diff.DeclaredTables) > 0 {
		return diff
	}
	completed := *diff
	completed.DeclaredTables = desired.Tables
	return &completed
}
