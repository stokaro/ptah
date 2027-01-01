package mysqllike_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/engine/builtin/internal/dialects/mysqllike"
	"ptah.run/internal/devclean/mysqlreplay"
	"ptah.run/internal/devclean/replay"
)

func TestMySQLRenderer_ViewsAndTriggers(t *testing.T) {
	c := qt.New(t)

	sql := renderMySQL(t,
		ast.NewCreateView("active_users").
			SetReplace().
			SetBody("SELECT id FROM users WHERE deleted_at IS NULL"),
		ast.NewCreateTrigger("set_updated_at", "users").
			SetTiming("BEFORE").
			SetEvent("UPDATE").
			SetBody("SET NEW.updated_at = NOW()").
			SetReplace(),
	)

	c.Assert(sql, qt.Contains, "CREATE OR REPLACE VIEW `active_users` AS")
	c.Assert(sql, qt.Contains, "DROP TRIGGER IF EXISTS `set_updated_at`;")
	c.Assert(sql, qt.Contains, "CREATE TRIGGER `set_updated_at` BEFORE UPDATE ON `users` FOR EACH ROW SET NEW.updated_at = NOW();")
}

// Rendering a materialized view as a comment here would let
// `ptah schema render --dialect mysql` exit 0 on a model the MySQL planner
// refuses at apply time. Issue #931 item 3: the two surfaces have to agree, and
// the planner's answer is the one that stands.
func TestMySQLRenderer_MaterializedViewIsRefused(t *testing.T) {
	c := qt.New(t)

	err := ast.NewCreateMaterializedView("user_stats").
		SetBody("SELECT id, COUNT(*) FROM users GROUP BY id").
		Accept(mysqllike.New("mysql"))

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, ".*materialized views are not supported by MySQL or MariaDB.*")
}

func TestMySQLRenderer_ConstraintColumnParts(t *testing.T) {
	c := qt.New(t)

	table := ast.NewCreateTable("t1").
		AddColumn(ast.NewColumn("id", "tinytext").SetNotNull()).
		AddConstraint(&ast.ConstraintNode{
			Type:    ast.PrimaryKeyConstraint,
			Columns: []string{"id"},
			ColumnParts: []ast.ConstraintColumn{{
				Name:   "id",
				Prefix: "7",
				Desc:   true,
			}},
		})

	sql := renderMySQL(t, table)

	c.Assert(sql, qt.Contains, "PRIMARY KEY (`id` (7) DESC)")
}

func TestMySQLRenderer_EmptyLiteralDefault(t *testing.T) {
	c := qt.New(t)

	table := ast.NewCreateTable("users").
		AddColumn(ast.NewColumn("name", "varchar(255)").SetNotNull().SetDefault(""))

	sql := renderMySQL(t, table)

	c.Assert(sql, qt.Contains, "`name` varchar(255) NOT NULL DEFAULT ''")
}

func TestMySQLRenderer_TypedLiteralDefaults(t *testing.T) {
	c := qt.New(t)

	table := ast.NewCreateTable("products").
		AddColumn(ast.NewColumn("archived", "BOOLEAN").SetNotNull().SetDefault("false")).
		AddColumn(ast.NewColumn("published", "BOOL").SetNotNull().SetDefault("true")).
		AddColumn(ast.NewColumn("views", "integer").SetNotNull().SetDefault("42")).
		AddColumn(ast.NewColumn("status", "enum('draft','active')").SetNotNull().SetDefault("draft")).
		AddColumn(ast.NewColumn("token", "varbinary(16)").SetDefault("abc")).
		AddColumn(ast.NewColumn("created_at", "TIMESTAMP").SetNotNull().SetDefault("CURRENT_TIMESTAMP"))

	sql := renderMySQL(t, table)

	c.Assert(sql, qt.Contains, "`archived` BOOLEAN NOT NULL DEFAULT 0")
	c.Assert(sql, qt.Contains, "`published` BOOL NOT NULL DEFAULT 1")
	c.Assert(sql, qt.Contains, "`views` integer NOT NULL DEFAULT 42")
	c.Assert(sql, qt.Contains, "`status` enum('draft','active') NOT NULL DEFAULT 'draft'")
	c.Assert(sql, qt.Contains, "`token` varbinary(16) DEFAULT 'abc'")
	c.Assert(sql, qt.Contains, "`created_at` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP")
	c.Assert(sql, qt.Not(qt.Contains), "DEFAULT 'false'")
}

func TestMySQLRenderer_ColumnCharsetCollate(t *testing.T) {
	c := qt.New(t)

	column := ast.NewColumn("name", "varchar(255)").SetCollate("hebrew_general_ci").SetNotNull()
	facets, err := mysqlschema.WithColumnSettings(column.Facets, mysqlschema.ColumnSettings{Charset: "hebrew"})
	c.Assert(err, qt.IsNil)
	column.Facets = facets
	table := ast.NewCreateTable("users").AddColumn(column)

	sql := renderMySQL(t, table)

	c.Assert(sql, qt.Contains, "`name` varchar(255) CHARACTER SET hebrew COLLATE hebrew_general_ci NOT NULL")
}

func TestMySQLRenderer_JSONColumnRemainsNativeJSON(t *testing.T) {
	c := qt.New(t)

	table := ast.NewCreateTable("users").
		AddColumn(ast.NewColumn("payload", "json").SetNotNull())

	sql := renderMySQL(t, table)

	c.Assert(sql, qt.Contains, "`payload` json NOT NULL")
	c.Assert(sql, qt.Not(qt.Contains), "json_valid")
}

func TestMySQLRenderer_NamedColumnCheckRemainsInline(t *testing.T) {
	c := qt.New(t)

	table := ast.NewCreateTable("products").
		AddColumn(ast.NewColumn("quantity", "integer").SetNotNull().SetCheck("quantity > 0").SetCheckName("products_quantity_check"))

	sql := renderMySQL(t, table)

	c.Assert(sql, qt.Contains, "`quantity` integer NOT NULL CONSTRAINT `products_quantity_check` CHECK (quantity > 0)")
}

func TestMySQLRenderer_IndexParts(t *testing.T) {
	c := qt.New(t)

	sql := renderMySQL(t,
		ast.NewIndex("idx_users_rank", "users", "rank").
			SetParts([]ast.IndexPart{{Name: "rank", Desc: true}}),
		ast.NewIndex("idx_users_name", "users", "name").
			SetParts([]ast.IndexPart{{Name: "name", Prefix: "64"}}),
		ast.NewIndex("idx_users_lower_name", "users", "lower(name)").
			SetParts([]ast.IndexPart{{Expr: "lower(name)"}}),
	)

	c.Assert(sql, qt.Contains, "CREATE INDEX `idx_users_rank` ON `users` (`rank` DESC);")
	c.Assert(sql, qt.Contains, "CREATE INDEX `idx_users_name` ON `users` (`name` (64));")
	c.Assert(sql, qt.Contains, "CREATE INDEX `idx_users_lower_name` ON `users` ((lower(name)));")
}

func TestMySQLRenderer_FulltextIndexParser(t *testing.T) {
	c := qt.New(t)

	index := ast.NewIndex("idx_users_bio", "users", "bio")
	index.Type = "FULLTEXT"
	index.Facets = must.Must(schemaext.NewFacets(&mysqlschema.DesiredIndex{Parser: "ngram"}))

	sql := renderMySQL(t, index)

	c.Assert(sql, qt.Contains, "CREATE FULLTEXT INDEX `idx_users_bio` ON `users` (`bio`) WITH PARSER `ngram`;")
	for _, service := range mysqlreplay.Services() {
		c.Assert(service.Guard.Validate(sql, replay.Scope{Database: "dev"}), qt.IsNil, qt.Commentf("%s", service.Dialect))
	}
}

func TestMySQLRenderer_EscapesReservedIdentifiers(t *testing.T) {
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

	sql := renderMySQL(t, table, index)

	c.Assert(sql, qt.Contains, "CREATE TABLE `user` (")
	c.Assert(sql, qt.Contains, "`order` int NOT NULL")
	c.Assert(sql, qt.Contains, "`key` varchar(32)")
	c.Assert(sql, qt.Contains, "CONSTRAINT `user_order_key` UNIQUE (`order`, `key`)")
	c.Assert(sql, qt.Contains, "CREATE INDEX `idx_user_order` ON `user` (`order`);")
}

func TestMySQLRenderer_EscapesEmbeddedBackticks(t *testing.T) {
	c := qt.New(t)

	sql := renderMySQL(t,
		ast.NewCreateTable("tenant`data").
			AddColumn(ast.NewColumn("order`key", "int")),
	)

	c.Assert(sql, qt.Contains, "CREATE TABLE `tenant``data` (")
	c.Assert(sql, qt.Contains, "`order``key` int")
}

func TestMySQLRenderer_PreservesCanonicalLiteralDotReference(t *testing.T) {
	c := qt.New(t)

	sql := renderMySQL(t,
		ast.NewCreateTable(`"tenant.data"`).
			AddColumn(ast.NewColumn("id", "int")),
		ast.NewIndex("idx_tenant_data", `"tenant.data"`, "id"),
	)

	c.Assert(sql, qt.Contains, "CREATE TABLE `tenant.data` (")
	c.Assert(sql, qt.Contains, "CREATE INDEX `idx_tenant_data` ON `tenant.data` (`id`);")
}

func TestMySQLRenderer_PreservesLiteralDelimiterContent(t *testing.T) {
	c := qt.New(t)

	sql := renderMySQL(t,
		ast.NewCreateTable("\"`tenant`\"").
			AddColumn(ast.NewColumn("id", "int")),
	)

	c.Assert(sql, qt.Contains, "CREATE TABLE ```tenant``` (")
}
