package atlasmigrate_test

import (
	"testing"

	"ptah.run/internal/migrationwrite"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
)

func TestParseQualifier_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want string
	}{
		{name: "empty is zero", raw: "", want: ""},
		{name: "blank is zero", raw: "   ", want: ""},
		{name: "plain identifier", raw: "market", want: "market"},
		{name: "trimmed", raw: "  tenant_1  ", want: "tenant_1"},
		{name: "mixed case preserved", raw: "Tenant", want: "Tenant"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			qualifier, err := migrationwrite.ParseQualifier(test.raw)
			c.Assert(err, qt.IsNil)
			c.Assert(qualifier.Name(), qt.Equals, test.want)
			c.Assert(qualifier.IsZero(), qt.Equals, test.want == "")
		})
	}
}

func TestParseQualifier_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		wantErr string
	}{
		{
			name:    "dot",
			raw:     "bad.name",
			wantErr: `invalid --qualifier "bad\.name": character '\.' is not allowed in a schema qualifier`,
		},
		{
			name:    "double quote",
			raw:     `te"nant`,
			wantErr: `invalid --qualifier "te\\"nant": character '"' is not allowed in a schema qualifier`,
		},
		{
			name:    "backtick",
			raw:     "te`nant",
			wantErr: "invalid --qualifier \"te`nant\": character '`' is not allowed in a schema qualifier",
		},
		{
			name:    "newline",
			raw:     "ten\nant",
			wantErr: `invalid --qualifier "ten\\nant": control characters are not allowed`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			qualifier, err := migrationwrite.ParseQualifier(test.raw)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(qualifier.IsZero(), qt.IsTrue)
		})
	}
}

func TestQualifierValidateScope_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		schemas []string
	}{
		{name: "postgres no schemas", dialect: platform.Postgres},
		{name: "postgres one schema", dialect: platform.Postgres, schemas: []string{"app"}},
		{name: "mysql", dialect: platform.MySQL},
		{name: "mariadb", dialect: platform.MariaDB},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			qualifier, err := migrationwrite.ParseQualifier("tenant")
			c.Assert(err, qt.IsNil)
			c.Assert(qualifier.ValidateScope(test.dialect, test.schemas), qt.IsNil)
		})
	}
}

func TestQualifierValidateScope_FailurePath(t *testing.T) {
	t.Run("unsupported dialect", func(t *testing.T) {
		c := qt.New(t)
		qualifier, err := migrationwrite.ParseQualifier("tenant")
		c.Assert(err, qt.IsNil)
		c.Assert(qualifier.ValidateScope(platform.SQLite, nil), qt.ErrorMatches,
			`(?s)atlas migrate diff --qualifier is not supported for dialect "sqlite": SQLite.s qualified form names an ATTACHed database.*`)
	})

	// An engine only an executable provider serves names its objects by its
	// provider's rules, which the qualifier was never measured against.
	t.Run("an engine a provider serves", func(t *testing.T) {
		c := qt.New(t)
		qualifier, err := migrationwrite.ParseQualifier("tenant")
		c.Assert(err, qt.IsNil)
		c.Assert(qualifier.ValidateScope("ydb", nil), qt.ErrorMatches,
			`(?s)atlas migrate diff --qualifier is not supported for dialect "ydb": the engine is not built in, .*`)
		c.Assert(qualifier.ApplyToPlan("ydb", &schemamodel.Database{}, []ast.Node{ast.NewCreateTable("users")}),
			qt.ErrorMatches, `(?s)atlas migrate diff --qualifier is not supported for dialect "ydb": the engine is not built in, .*`)
	})

	t.Run("multiple schema scope", func(t *testing.T) {
		c := qt.New(t)
		qualifier, err := migrationwrite.ParseQualifier("tenant")
		c.Assert(err, qt.IsNil)
		c.Assert(qualifier.ValidateScope(platform.Postgres, []string{"app", "audit"}), qt.ErrorMatches,
			`atlas migrate diff --qualifier "tenant" requires a single schema scope, got --schema "app,audit"`)
	})

	t.Run("zero qualifier skips validation", func(t *testing.T) {
		c := qt.New(t)
		c.Assert(migrationwrite.Qualifier{}.ValidateScope(platform.SQLite, []string{"a", "b"}), qt.IsNil)
	})
}

func mustParseQualifier(c *qt.C, raw string) migrationwrite.Qualifier {
	c.Helper()
	qualifier, err := migrationwrite.ParseQualifier(raw)
	c.Assert(err, qt.IsNil)
	return qualifier
}

func renderQualified(c *qt.C, dialect string, nodes ...ast.Node) string {
	c.Helper()
	output, err := builtin.RenderSQLWithCapabilities(dialect, capability.ForDialect(dialect), nodes...)
	c.Assert(err, qt.IsNil)
	return output
}

func TestQualifierApplyToPlan_HappyPath(t *testing.T) {
	t.Run("postgres create table with foreign key", func(t *testing.T) {
		c := qt.New(t)
		table := ast.NewCreateTable("users").
			AddColumn(ast.NewColumn("id", "SERIAL").SetPrimary()).
			AddColumn(ast.NewColumn("org_id", "INTEGER").SetForeignKey("orgs", "id", "fk_users_org"))
		qualifier := mustParseQualifier(c, "tenant")

		err := qualifier.ApplyToPlan(platform.Postgres, &schemamodel.Database{}, []ast.Node{table})

		c.Assert(err, qt.IsNil)
		sql := renderQualified(c, platform.Postgres, table)
		c.Assert(sql, qt.Contains, `CREATE TABLE "tenant"."users"`)
		c.Assert(sql, qt.Contains, `REFERENCES "tenant"."orgs"`)
	})

	t.Run("postgres alter table add constraint and index", func(t *testing.T) {
		c := qt.New(t)
		alter := &ast.AlterTableNode{
			Name: "users",
			Operations: []ast.AlterOperation{
				&ast.AddConstraintOperation{Constraint: &ast.ConstraintNode{
					Type:    ast.ForeignKeyConstraint,
					Name:    "fk_users_org",
					Columns: []string{"org_id"},
					Reference: &ast.ForeignKeyRef{
						Table:  "orgs",
						Column: "id",
					},
				}},
			},
		}
		index := &ast.IndexNode{Name: "idx_users_email", Table: "users", Columns: []string{"email"}}
		qualifier := mustParseQualifier(c, "tenant")

		err := qualifier.ApplyToPlan(platform.Postgres, &schemamodel.Database{}, []ast.Node{alter, index})

		c.Assert(err, qt.IsNil)
		sql := renderQualified(c, platform.Postgres, alter, index)
		c.Assert(sql, qt.Contains, `ALTER TABLE "tenant"."users"`)
		c.Assert(sql, qt.Contains, `REFERENCES "tenant"."orgs"`)
		c.Assert(sql, qt.Contains, `CREATE INDEX "idx_users_email" ON "tenant"."users"`)
	})

	t.Run("postgres drop index and drop table", func(t *testing.T) {
		c := qt.New(t)
		dropIndex := ast.NewDropIndex("idx_users_email").SetTable("users")
		dropTable := ast.NewDropTable("orders")
		qualifier := mustParseQualifier(c, "tenant")

		err := qualifier.ApplyToPlan(platform.Postgres, &schemamodel.Database{}, []ast.Node{dropIndex, dropTable})

		c.Assert(err, qt.IsNil)
		sql := renderQualified(c, platform.Postgres, dropIndex, dropTable)
		c.Assert(sql, qt.Contains, `DROP INDEX "tenant"."idx_users_email"`)
		c.Assert(sql, qt.Contains, `DROP TABLE "tenant"."orders"`)
	})

	t.Run("existing single schema qualification is replaced", func(t *testing.T) {
		c := qt.New(t)
		table := ast.NewCreateTable("app.users").
			AddColumn(ast.NewColumn("id", "SERIAL").SetPrimary())
		qualifier := mustParseQualifier(c, "tenant")

		err := qualifier.ApplyToPlan(platform.Postgres, &schemamodel.Database{}, []ast.Node{table})

		c.Assert(err, qt.IsNil)
		sql := renderQualified(c, platform.Postgres, table)
		c.Assert(sql, qt.Contains, `CREATE TABLE "tenant"."users"`)
	})

	t.Run("mysql create index uses backtick quoting", func(t *testing.T) {
		c := qt.New(t)
		index := &ast.IndexNode{Name: "idx_users_email", Table: "users", Columns: []string{"email"}}
		qualifier := mustParseQualifier(c, "market")

		err := qualifier.ApplyToPlan(platform.MySQL, &schemamodel.Database{}, []ast.Node{index})

		c.Assert(err, qt.IsNil)
		sql := renderQualified(c, platform.MySQL, index)
		c.Assert(sql, qt.Contains, "ON `market`.`users`")
	})

	t.Run("comments pass through untouched", func(t *testing.T) {
		c := qt.New(t)
		comment := ast.NewComment("WARNING: destructive operation")
		qualifier := mustParseQualifier(c, "tenant")

		err := qualifier.ApplyToPlan(platform.Postgres, &schemamodel.Database{}, []ast.Node{comment})

		c.Assert(err, qt.IsNil)
		c.Assert(comment.Text, qt.Equals, "WARNING: destructive operation")
	})

	t.Run("zero qualifier leaves nodes untouched", func(t *testing.T) {
		c := qt.New(t)
		table := ast.NewCreateTable("users")

		err := migrationwrite.Qualifier{}.ApplyToPlan(platform.Postgres, &schemamodel.Database{}, []ast.Node{table})

		c.Assert(err, qt.IsNil)
		c.Assert(table.Name, qt.Equals, "users")
	})
}

func TestQualifierApplyToPlan_RenameTableKeepsDestinationInScope(t *testing.T) {
	tests := []struct {
		dialect, target, wantTarget string
	}{
		{platform.Postgres, "people", "people"},
		{platform.MySQL, "original.people", "tenant.people"},
	}
	for _, test := range tests {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)
			qualifier := mustParseQualifier(c, "tenant")
			rename := &ast.RenameTableOperation{NewName: test.target}
			alter := &ast.AlterTableNode{Name: "original.users", Operations: []ast.AlterOperation{rename}}

			err := qualifier.ApplyToPlan(test.dialect, &schemamodel.Database{}, []ast.Node{alter})

			c.Assert(err, qt.IsNil)
			c.Assert(alter.Name, qt.Equals, "tenant.users")
			c.Assert(rename.NewName, qt.Equals, test.wantTarget)
		})
	}
}

func TestQualifierApplyToPlan_FailurePath(t *testing.T) {
	t.Run("unsupported dialect", func(t *testing.T) {
		c := qt.New(t)
		qualifier := mustParseQualifier(c, "tenant")
		err := qualifier.ApplyToPlan(platform.SQLite, &schemamodel.Database{}, []ast.Node{ast.NewCreateTable("users")})
		c.Assert(err, qt.ErrorMatches, `(?s)atlas migrate diff --qualifier is not supported for dialect "sqlite": SQLite.s qualified form names an ATTACHed database.*`)
	})

	t.Run("unsupported statement kind", func(t *testing.T) {
		c := qt.New(t)
		qualifier := mustParseQualifier(c, "tenant")
		err := qualifier.ApplyToPlan(platform.Postgres, &schemamodel.Database{}, []ast.Node{ast.NewEnum("status", "a", "b")})
		c.Assert(err, qt.ErrorMatches, `atlas migrate diff --qualifier "tenant" does not support \*ast\.EnumNode statements yet`)
	})

	t.Run("unsupported alter operation kind", func(t *testing.T) {
		c := qt.New(t)
		qualifier := mustParseQualifier(c, "tenant")
		alter := &ast.AlterTableNode{
			Name:       "users",
			Operations: []ast.AlterOperation{&ast.AlterColumnOperation{ColumnName: "email"}},
		}
		err := qualifier.ApplyToPlan(platform.Postgres, &schemamodel.Database{}, []ast.Node{alter})
		c.Assert(err, qt.ErrorMatches, `atlas migrate diff --qualifier "tenant" cannot qualify an alteration of column "email" on table "users"`)
	})

	t.Run("plan spanning several schemas", func(t *testing.T) {
		c := qt.New(t)
		qualifier := mustParseQualifier(c, "tenant")
		nodes := []ast.Node{
			ast.NewCreateTable("app.users"),
			ast.NewCreateTable("audit.logs"),
		}
		err := qualifier.ApplyToPlan(platform.Postgres, &schemamodel.Database{}, nodes)
		c.Assert(err, qt.ErrorMatches, `found 2 schemas when migration plan is scoped to one: \["app" "audit"\]`)
	})

	t.Run("enum typed column", func(t *testing.T) {
		c := qt.New(t)
		qualifier := mustParseQualifier(c, "tenant")
		desired := &schemamodel.Database{Enums: []schemamodel.Enum{{Name: "enum_user_status"}}}
		table := ast.NewCreateTable("users").
			AddColumn(ast.NewColumn("status", "enum_user_status"))
		err := qualifier.ApplyToPlan(platform.Postgres, desired, []ast.Node{table})
		c.Assert(err, qt.ErrorMatches,
			`(?s)atlas migrate diff --qualifier "tenant": table "users" column "status" uses enum type "enum_user_status"\. A table name is a field of the planned node and is rewritten.*`)
	})

	t.Run("drop index without owning table", func(t *testing.T) {
		c := qt.New(t)
		qualifier := mustParseQualifier(c, "tenant")
		err := qualifier.ApplyToPlan(platform.Postgres, &schemamodel.Database{}, []ast.Node{ast.NewDropIndex("idx_orphan")})
		c.Assert(err, qt.ErrorMatches,
			`atlas migrate diff --qualifier "tenant" cannot qualify DROP INDEX "idx_orphan" without its owning table`)
	})
}

func TestQualifierTableMetadata(t *testing.T) {
	c := qt.New(t)
	qualifier := mustParseQualifier(c, "tenant")
	table := &ast.AlterTableNode{Name: "users", Operations: []ast.AlterOperation{
		&ast.SetCommentOperation{Comment: "people"},
		&ast.SetCommentOperation{Column: "email", Comment: "address"},
		&ast.SetConstraintCommentOperation{Constraint: "ck", Comment: "check"},
	}}
	nodes := []ast.Node{table}
	c.Assert(qualifier.ApplyToPlan(platform.Postgres, &schemamodel.Database{}, nodes), qt.IsNil)
	sql := renderQualified(c, platform.Postgres, nodes...)
	c.Assert(sql, qt.Contains, `COMMENT ON TABLE "tenant"."users"`)
	c.Assert(sql, qt.Contains, `COMMENT ON COLUMN "tenant"."users"."email"`)
	c.Assert(sql, qt.Contains, `COMMENT ON CONSTRAINT "ck" ON "tenant"."users"`)
}

func TestQualifierIndexAndCollation(t *testing.T) {
	c := qt.New(t)
	qualifier := mustParseQualifier(c, "tenant")
	index := &ast.IndexNode{Table: "users", Name: "idx", Columns: []string{"id"}}
	table := &ast.AlterTableNode{Name: "users", Operations: []ast.AlterOperation{
		&ast.SetTableCollationOperation{Collation: "utf8mb4_bin"},
		&ast.AlterIndexVisibilityOperation{IndexName: "old", Invisible: true},
		&ast.ReplaceIndexOperation{Index: index, Drops: []string{"idx"}},
	}}
	c.Assert(qualifier.ApplyToPlan(platform.MySQL, &schemamodel.Database{}, []ast.Node{table}), qt.IsNil)
	c.Assert(table.Name, qt.Equals, "tenant.users")
	c.Assert(index.Table, qt.Equals, "tenant.users")
}
