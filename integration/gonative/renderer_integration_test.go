//go:build integration

package gonative_test

import (
	"database/sql"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	_ "github.com/go-sql-driver/mysql" // registers the MySQL driver for database/sql
	_ "github.com/jackc/pgx/v5/stdlib" // registers the pgx driver for database/sql

	"ptah.run/core/ast"
	"ptah.run/engine/builtin"
	"ptah.run/internal/dbtarget"
)

// skipIfNoPostgreSQLRenderer skips only when POSTGRES_TEST_DSN is absent; a bad configured DSN fails.
func skipIfNoPostgreSQLRenderer(t *testing.T) string {
	t.Helper()
	return requireReachableEngine(t, dbtarget.PostgreSQL, "pgx", "PostgreSQL")
}

// skipIfNoMySQLRenderer skips only when MYSQL_TEST_DSN is absent; a bad configured DSN fails.
func skipIfNoMySQLRenderer(t *testing.T) string {
	t.Helper()
	return requireReachableEngine(t, dbtarget.MySQL, "mysql", "MySQL")
}

// skipIfNoMariaDBRenderer skips only when MARIADB_TEST_DSN is absent; a bad configured DSN fails.
func skipIfNoMariaDBRenderer(t *testing.T) string {
	t.Helper()
	return requireReachableEngine(t, dbtarget.MariaDB, "mysql", "MariaDB")
}

func TestRenderer_DialectSpecificSQL(t *testing.T) {
	for _, row := range []struct {
		dialect, driver, scope string
		engine                 dbtarget.Engine
		contains, excludes     []string
		table                  *ast.CreateTableNode
	}{
		{dialect: "postgresql", engine: dbtarget.PostgreSQL, driver: "pgx", scope: "table_schema = 'public'", contains: []string{"SERIAL"}, excludes: []string{"AUTO_INCREMENT", "ENGINE"}, table: &ast.CreateTableNode{
			Name: "test_users",
			Columns: []*ast.ColumnNode{
				{
					Name:     "id",
					Type:     "SERIAL",
					Primary:  true,
					Nullable: false,
				},
				{
					Name:     "email",
					Type:     "VARCHAR(255)",
					Unique:   true,
					Nullable: false,
				},
				{
					Name:     "name",
					Type:     "VARCHAR(100)",
					Nullable: true,
				},
			},
		}},
		{dialect: "mysql", engine: dbtarget.MySQL, driver: "mysql", scope: "table_schema = DATABASE()", contains: []string{"AUTO_INCREMENT", "ENGINE=InnoDB"}, excludes: []string{"SERIAL"}, table: &ast.CreateTableNode{
			Name: "test_users",
			Columns: []*ast.ColumnNode{
				{
					Name:     "id",
					Type:     "INT",
					Primary:  true,
					AutoInc:  true,
					Nullable: false,
				},
				{
					Name:     "email",
					Type:     "VARCHAR(255)",
					Unique:   true,
					Nullable: false,
				},
				{
					Name:     "status",
					Type:     "ENUM('active', 'inactive')",
					Nullable: false,
				},
			},
			Options: map[string]string{
				"ENGINE": "InnoDB",
			},
		}},
		{dialect: "mariadb", engine: dbtarget.MariaDB, driver: "mysql", scope: "table_schema = DATABASE()", contains: []string{"AUTO_INCREMENT", "ENGINE=InnoDB"}, excludes: []string{"SERIAL"}, table: &ast.CreateTableNode{
			Name: "test_products",
			Columns: []*ast.ColumnNode{
				{
					Name:     "id",
					Type:     "INT",
					Primary:  true,
					AutoInc:  true,
					Nullable: false,
				},
				{
					Name:     "name",
					Type:     "VARCHAR(255)",
					Nullable: false,
				},
				{
					Name:     "category",
					Type:     "ENUM('electronics', 'books', 'clothing')",
					Nullable: false,
				},
			},
			Options: map[string]string{
				"ENGINE": "InnoDB",
			},
		}},
	} {
		t.Run(row.dialect, func(t *testing.T) {
			c := qt.New(t)
			db, err := sql.Open(row.driver, dbtarget.ScratchDSN(c, row.engine))
			c.Assert(err, qt.IsNil)
			defer db.Close()
			name := row.table.Name
			before, err := builtin.RenderSQL(row.dialect, &ast.DropTableNode{Name: name, IfExists: true})
			c.Assert(err, qt.IsNil)
			c.Assert(legacyRenderedSQL(before), qt.Contains, "DROP TABLE IF EXISTS "+name)
			_, err = db.ExecContext(c.Context(), before)
			c.Assert(err, qt.IsNil)
			create, err := builtin.RenderSQL(row.dialect, row.table)
			c.Assert(err, qt.IsNil)
			c.Assert(legacyRenderedSQL(create), qt.Contains, "CREATE TABLE "+name)
			for _, want := range row.contains {
				c.Assert(create, qt.Contains, want)
			}
			for _, unwanted := range row.excludes {
				c.Assert(create, qt.Not(qt.Contains), unwanted)
			}
			_, err = db.ExecContext(c.Context(), create)
			c.Assert(err, qt.IsNil)
			var found string
			err = db.QueryRowContext(c.Context(), "SELECT table_name FROM information_schema.tables WHERE "+row.scope+" AND table_name = '"+name+"'").Scan(&found)
			c.Assert(err, qt.IsNil)
			c.Assert(found, qt.Equals, name)
			drop, err := builtin.RenderSQL(row.dialect, &ast.DropTableNode{Name: name})
			c.Assert(err, qt.IsNil)
			c.Assert(legacyRenderedSQL(drop), qt.Contains, "DROP TABLE "+name)
			_, err = db.ExecContext(c.Context(), drop)
			c.Assert(err, qt.IsNil)
		})
	}
}

func TestRenderer_ReservedIdentifiersExecute(t *testing.T) {
	tests := []struct {
		name         string
		dialect      string
		skipFunc     func(*testing.T) string
		driver       string
		cleanupTable string
	}{
		{
			name:         "PostgreSQL reserved identifiers",
			dialect:      "postgres",
			skipFunc:     skipIfNoPostgreSQLRenderer,
			driver:       "pgx",
			cleanupTable: `"user"`,
		},
		{
			name:         "MySQL reserved identifiers",
			dialect:      "mysql",
			skipFunc:     skipIfNoMySQLRenderer,
			driver:       "mysql",
			cleanupTable: "`user`",
		},
		{
			name:         "MariaDB reserved identifiers",
			dialect:      "mariadb",
			skipFunc:     skipIfNoMariaDBRenderer,
			driver:       "mysql",
			cleanupTable: "`user`",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dsn := tt.skipFunc(t)
			c := qt.New(t)

			db, err := sql.Open(tt.driver, dsn)
			c.Assert(err, qt.IsNil)
			defer db.Close()

			_, _ = db.Exec("DROP TABLE IF EXISTS " + tt.cleanupTable)
			defer func() { _, _ = db.Exec("DROP TABLE IF EXISTS " + tt.cleanupTable) }()

			table := ast.NewCreateTable("user").
				AddColumn(ast.NewColumn("order", "INTEGER").SetNotNull()).
				AddColumn(ast.NewColumn("key", "VARCHAR(32)")).
				AddConstraint(&ast.ConstraintNode{
					Type:    ast.UniqueConstraint,
					Name:    "user_order_key",
					Columns: []string{"order", "key"},
				})
			index := ast.NewIndex("idx_user_order", "user", "order")

			sqlText, err := builtin.RenderSQL(tt.dialect, table, index)
			c.Assert(err, qt.IsNil)

			for _, statement := range executableStatements(sqlText) {
				_, err = db.Exec(statement)
				c.Assert(err, qt.IsNil, qt.Commentf("Failed to execute %s statement: %s", tt.dialect, statement))
			}
		})
	}
}

func executableStatements(sqlText string) []string {
	lines := strings.Split(sqlText, "\n")
	statements := make([]string, 0, len(lines))
	var current strings.Builder
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "--") {
			continue
		}
		current.WriteString(line)
		current.WriteByte('\n')
		if !strings.HasSuffix(line, ";") {
			continue
		}
		statements = append(statements, strings.TrimSpace(current.String()))
		current.Reset()
	}
	if tail := strings.TrimSpace(current.String()); tail != "" {
		statements = append(statements, tail)
	}
	return statements
}

// TestDropIndex_Integration tests DROP INDEX functionality across all dialects
func TestDropIndex_Integration(t *testing.T) {
	tests := []struct {
		name     string
		dialect  string
		skipFunc func(*testing.T) string
		driver   string
		setupSQL string
		contains []string
	}{
		{
			name:     "PostgreSQL DROP INDEX",
			dialect:  "postgresql",
			skipFunc: skipIfNoPostgreSQLRenderer,
			driver:   "pgx",
			setupSQL: "CREATE TABLE test_drop_index (id SERIAL PRIMARY KEY, email VARCHAR(255)); CREATE INDEX idx_test_email ON test_drop_index(email);",
			contains: []string{"DROP INDEX", "IF EXISTS", "idx_test_email"},
		},
		{
			name:     "MySQL DROP INDEX",
			dialect:  "mysql",
			skipFunc: skipIfNoMySQLRenderer,
			driver:   "mysql",
			setupSQL: "CREATE TABLE test_drop_index (id INT AUTO_INCREMENT PRIMARY KEY, email VARCHAR(255)); CREATE INDEX idx_test_email ON test_drop_index(email)",
			contains: []string{"DROP INDEX", "idx_test_email", "ON test_drop_index"},
		},
		{
			name:     "MariaDB DROP INDEX",
			dialect:  "mariadb",
			skipFunc: skipIfNoMariaDBRenderer,
			driver:   "mysql",
			setupSQL: "CREATE TABLE test_drop_index (id INT AUTO_INCREMENT PRIMARY KEY, email VARCHAR(255)); CREATE INDEX idx_test_email ON test_drop_index(email)",
			contains: []string{"DROP INDEX", "idx_test_email", "ON test_drop_index"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dsn := tt.skipFunc(t)
			c := qt.New(t)

			db, err := sql.Open(tt.driver, dsn)
			c.Assert(err, qt.IsNil)
			defer db.Close()

			// Clean up any existing objects
			_, _ = db.Exec("DROP TABLE IF EXISTS test_drop_index")

			// Setup test table and index (split into separate statements)
			if tt.dialect == "postgresql" {
				_, err = db.Exec("CREATE TABLE test_drop_index (id SERIAL PRIMARY KEY, email VARCHAR(255))")
				c.Assert(err, qt.IsNil)
				_, err = db.Exec("CREATE INDEX idx_test_email ON test_drop_index(email)")
				c.Assert(err, qt.IsNil)
			} else {
				// MySQL/MariaDB
				_, err = db.Exec("CREATE TABLE test_drop_index (id INT AUTO_INCREMENT PRIMARY KEY, email VARCHAR(255))")
				c.Assert(err, qt.IsNil)
				_, err = db.Exec("CREATE INDEX idx_test_email ON test_drop_index(email)")
				c.Assert(err, qt.IsNil)
			}

			// Test DROP INDEX
			var dropIndex *ast.DropIndexNode
			if tt.dialect == "postgresql" {
				// PostgreSQL supports IF EXISTS
				dropIndex = ast.NewDropIndex("idx_test_email").
					SetTable("test_drop_index").
					SetIfExists().
					SetComment("Test drop index")
			} else {
				// MySQL/MariaDB - don't use IF EXISTS for compatibility
				dropIndex = ast.NewDropIndex("idx_test_email").
					SetTable("test_drop_index").
					SetComment("Test drop index")
			}

			dropSQL, err := builtin.RenderSQL(tt.dialect, dropIndex)
			c.Assert(err, qt.IsNil)

			// Check for expected content
			for _, expected := range tt.contains {
				c.Assert(legacyRenderedSQL(dropSQL), qt.Contains, expected, qt.Commentf("Expected %q in DROP INDEX SQL for %s", expected, tt.dialect))
			}

			// Execute the DROP INDEX
			_, err = db.Exec(dropSQL)
			c.Assert(err, qt.IsNil)

			// Clean up
			_, _ = db.Exec("DROP TABLE IF EXISTS test_drop_index")
		})
	}
}

// TestCreateType_Integration tests CREATE TYPE functionality on PostgreSQL
func TestCreateType_Integration(t *testing.T) {
	tests := []struct {
		name       string
		dialect    string
		skipFunc   func(*testing.T) string
		driver     string
		createType func() *ast.CreateTypeNode
		contains   []string
		cleanupSQL string
	}{
		{
			name:     "PostgreSQL CREATE ENUM TYPE",
			dialect:  "postgresql",
			skipFunc: skipIfNoPostgreSQLRenderer,
			driver:   "pgx",
			createType: func() *ast.CreateTypeNode {
				enumDef := ast.NewEnumTypeDef("active", "inactive", "pending")
				return ast.NewCreateType("user_status", enumDef).
					SetComment("User status enumeration")
			},
			contains:   []string{"CREATE TYPE user_status AS ENUM", "'active'", "'inactive'", "'pending'"},
			cleanupSQL: "DROP TYPE IF EXISTS user_status",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dsn := tt.skipFunc(t)
			c := qt.New(t)

			db, err := sql.Open(tt.driver, dsn)
			c.Assert(err, qt.IsNil)
			defer db.Close()

			// Clean up any existing type
			_, err = db.Exec(tt.cleanupSQL)
			c.Assert(err, qt.IsNil)

			// Test CREATE TYPE
			createType := tt.createType()
			createSQL, err := builtin.RenderSQL(tt.dialect, createType)
			c.Assert(err, qt.IsNil)

			// Check for expected content
			for _, expected := range tt.contains {
				c.Assert(legacyRenderedSQL(createSQL), qt.Contains, expected, qt.Commentf("Expected %q in CREATE TYPE SQL for %s", expected, tt.dialect))
			}

			// Execute the CREATE TYPE if it should be executable
			_, err = db.Exec(createSQL)
			c.Assert(err, qt.IsNil, qt.Commentf("Failed to execute CREATE TYPE SQL for %s: %s", tt.dialect, createSQL))

			// Clean up
			_, err = db.Exec(tt.cleanupSQL)
			c.Assert(err, qt.IsNil)
		})
	}
}

// TestAlterType_Integration tests ALTER TYPE functionality on PostgreSQL
func TestAlterType_Integration(t *testing.T) {
	tests := []struct {
		name       string
		dialect    string
		skipFunc   func(*testing.T) string
		driver     string
		setupSQL   string
		alterType  func() *ast.AlterTypeNode
		contains   []string
		cleanupSQL string
	}{
		{
			name:     "PostgreSQL ALTER TYPE ADD VALUE",
			dialect:  "postgresql",
			skipFunc: skipIfNoPostgreSQLRenderer,
			driver:   "pgx",
			setupSQL: "CREATE TYPE test_status AS ENUM ('active', 'inactive');",
			alterType: func() *ast.AlterTypeNode {
				return ast.NewAlterType("test_status").
					AddOperation(ast.NewAddEnumValueOperation("pending").SetAfter("inactive"))
			},
			contains:   []string{"ALTER TYPE test_status ADD VALUE 'pending' AFTER 'inactive'"},
			cleanupSQL: "DROP TYPE IF EXISTS test_status",
		},
		{
			name:     "PostgreSQL ALTER TYPE RENAME VALUE",
			dialect:  "postgresql",
			skipFunc: skipIfNoPostgreSQLRenderer,
			driver:   "pgx",
			setupSQL: "CREATE TYPE test_priority AS ENUM ('low', 'medium', 'high');",
			alterType: func() *ast.AlterTypeNode {
				return ast.NewAlterType("test_priority").
					AddOperation(ast.NewRenameEnumValueOperation("medium", "normal"))
			},
			contains:   []string{"ALTER TYPE test_priority RENAME VALUE 'medium' TO 'normal'"},
			cleanupSQL: "DROP TYPE IF EXISTS test_priority",
		},
		{
			name:     "PostgreSQL ALTER TYPE RENAME TYPE",
			dialect:  "postgresql",
			skipFunc: skipIfNoPostgreSQLRenderer,
			driver:   "pgx",
			setupSQL: "CREATE TYPE old_type_name AS ENUM ('value1', 'value2');",
			alterType: func() *ast.AlterTypeNode {
				return ast.NewAlterType("old_type_name").
					AddOperation(ast.NewRenameTypeOperation("new_type_name"))
			},
			contains:   []string{"ALTER TYPE old_type_name RENAME TO new_type_name"},
			cleanupSQL: "DROP TYPE IF EXISTS new_type_name, old_type_name",
		},
		{
			name:     "PostgreSQL ALTER TYPE MULTIPLE OPERATIONS",
			dialect:  "postgresql",
			skipFunc: skipIfNoPostgreSQLRenderer,
			driver:   "pgx",
			setupSQL: "CREATE TYPE multi_status AS ENUM ('draft', 'published');",
			alterType: func() *ast.AlterTypeNode {
				return ast.NewAlterType("multi_status").
					AddOperation(ast.NewAddEnumValueOperation("archived").SetAfter("published")).
					AddOperation(ast.NewAddEnumValueOperation("pending").SetBefore("published"))
			},
			contains: []string{
				"ALTER TYPE multi_status ADD VALUE 'archived' AFTER 'published'",
				"ALTER TYPE multi_status ADD VALUE 'pending' BEFORE 'published'",
			},
			cleanupSQL: "DROP TYPE IF EXISTS multi_status",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dsn := tt.skipFunc(t)
			c := qt.New(t)

			db, err := sql.Open(tt.driver, dsn)
			c.Assert(err, qt.IsNil)
			defer db.Close()

			// Clean up any existing type
			_, err = db.Exec(tt.cleanupSQL)
			c.Assert(err, qt.IsNil)

			// Setup test type if needed
			_, err = db.Exec(tt.setupSQL)
			c.Assert(err, qt.IsNil)

			// Test ALTER TYPE
			alterType := tt.alterType()
			alterSQL, err := builtin.RenderSQL(tt.dialect, alterType)
			c.Assert(err, qt.IsNil)

			// Check for expected content
			for _, expected := range tt.contains {
				c.Assert(legacyRenderedSQL(alterSQL), qt.Contains, expected, qt.Commentf("Expected %q in ALTER TYPE SQL for %s", expected, tt.dialect))
			}

			// Execute the ALTER TYPE if it should be executable
			_, err = db.Exec(alterSQL)
			c.Assert(err, qt.IsNil, qt.Commentf("Failed to execute ALTER TYPE SQL for %s: %s", tt.dialect, alterSQL))

			// Clean up
			_, err = db.Exec(tt.cleanupSQL)
			c.Assert(err, qt.IsNil)
		})
	}
}
