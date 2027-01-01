package mysqllike_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/engine/builtin"
)

// withColumnSettings gives column the MySQL owner's settings, bound to the
// MySQL family, as the SQL parser declares them.
func withColumnSettings(c *qt.C, column *ast.ColumnNode, settings mysqlschema.ColumnSettings) *ast.ColumnNode {
	c.Helper()
	facets, err := mysqlschema.WithColumnSettings(column.Facets, settings)
	c.Assert(err, qt.IsNil)
	column.Facets = facets
	return column
}

func TestMariaDBRenderer_JSONColumnUsesLongtextCheck(t *testing.T) {
	c := qt.New(t)

	table := ast.NewCreateTable("users").
		AddColumn(ast.NewColumn("id", "int").SetNotNull()).
		AddColumn(ast.NewColumn("name", "json").SetNotNull())

	sql, err := builtin.RenderSQL("mariadb", table)

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, "`name` longtext CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL CHECK (json_valid(`name`))")
}

func TestMariaDBRenderer_JSONColumnPreservesExplicitCharsetCollate(t *testing.T) {
	c := qt.New(t)

	table := ast.NewCreateTable("users").
		AddColumn(withColumnSettings(c, ast.NewColumn("payload", "json").
			SetCollate("utf8_bin"), mysqlschema.ColumnSettings{Charset: "utf8"}))

	sql, err := builtin.RenderSQL("mariadb", table)

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, "`payload` longtext CHARACTER SET utf8 COLLATE utf8_bin CHECK (json_valid(`payload`))")
}

func TestMariaDBRenderer_ColumnOnUpdateExpression(t *testing.T) {
	c := qt.New(t)

	table := ast.NewCreateTable("users").
		AddColumn(withColumnSettings(c, ast.NewColumn("updated_at", "datetime(6)").
			SetNotNull().
			SetDefaultExpression("CURRENT_TIMESTAMP(6)"), mysqlschema.ColumnSettings{OnUpdate: "CURRENT_TIMESTAMP(6)"}))

	sql, err := builtin.RenderSQL("mariadb", table)

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, "`updated_at` datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)")
}

func TestMariaDBRenderer_NamedColumnCheckRendersAsTableConstraint(t *testing.T) {
	c := qt.New(t)

	table := ast.NewCreateTable("products").
		AddColumn(ast.NewColumn("id", "int").SetPrimary()).
		AddColumn(ast.NewColumn("quantity", "integer").SetNotNull().SetCheck("quantity > 0").SetCheckName("products_quantity_check"))

	sql, err := builtin.RenderSQL("mariadb", table)

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, "`quantity` integer NOT NULL,")
	c.Assert(sql, qt.Contains, "CONSTRAINT `products_quantity_check` CHECK (quantity > 0)")
	c.Assert(sql, qt.Not(qt.Contains), "`quantity` integer NOT NULL CONSTRAINT")
}

func TestMariaDBRenderer_EscapesReservedIdentifiers(t *testing.T) {
	c := qt.New(t)

	table := ast.NewCreateTable("user").
		AddColumn(ast.NewColumn("order", "int").SetNotNull()).
		AddColumn(ast.NewColumn("key", "varchar(32)")).
		AddConstraint(&ast.ConstraintNode{
			Type:    ast.UniqueConstraint,
			Name:    "user_order_key",
			Columns: []string{"order", "key"},
		})
	index := ast.NewIndex("idx_user_order", "user", "order")

	sql, err := builtin.RenderSQL("mariadb", table, index)

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, "CREATE TABLE `user` (")
	c.Assert(sql, qt.Contains, "`order` int NOT NULL")
	c.Assert(sql, qt.Contains, "`key` varchar(32)")
	c.Assert(sql, qt.Contains, "CONSTRAINT `user_order_key` UNIQUE (`order`, `key`)")
	c.Assert(sql, qt.Contains, "CREATE INDEX `idx_user_order` ON `user` (`order`);")
}

func TestMariaDBRenderer_EscapesEmbeddedBackticks(t *testing.T) {
	c := qt.New(t)

	sql, err := builtin.RenderSQL("mariadb",
		ast.NewCreateTable("tenant`data").
			AddColumn(ast.NewColumn("order`key", "int")),
	)

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, "CREATE TABLE `tenant``data` (")
	c.Assert(sql, qt.Contains, "`order``key` int")
}

// TestMariaDBRenderer_ColumnCheckNamedAfterItsColumnStaysOnTheColumn writes a
// CHECK named after its own column without a name, on the column. MariaDB
// 11.8.9 names a CHECK written on a column after the column, which is the name
// a MariaDB schema file gives it, and takes no name there: the unnamed
// spelling is the one that builds the declared column-level CHECK.
func TestMariaDBRenderer_ColumnCheckNamedAfterItsColumnStaysOnTheColumn(t *testing.T) {
	c := qt.New(t)

	table := ast.NewCreateTable("c").
		AddColumn(ast.NewColumn("id", "int").SetPrimary()).
		AddColumn(ast.NewColumn("a", "int").SetCheck("a > 0").SetCheckName("a"))

	sql, err := builtin.RenderSQL("mariadb", table)

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, "`a` int CHECK (a > 0)")
	c.Assert(sql, qt.Not(qt.Contains), "CONSTRAINT")
}
