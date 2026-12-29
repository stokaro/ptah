package sqlite_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/engine/builtin"
)

func TestRenderCreateTable(t *testing.T) {
	c := qt.New(t)

	table := ast.NewCreateTable("users").
		SetIfNotExists().
		AddColumn(ast.NewColumn("id", "BIGSERIAL").SetPrimary().SetAutoIncrement()).
		AddColumn(ast.NewColumn("email", "VARCHAR(255)").SetNotNull().SetUnique()).
		AddColumn(ast.NewColumn("active", "BOOLEAN").SetDefault("1")).
		AddColumn(ast.NewColumn("status", "ENUM").SetCheck("status IN ('active', 'inactive')")).
		AddConstraint(&ast.ConstraintNode{Type: ast.CheckConstraint, Name: "ck_email", Expression: "length(email) > 3"})
	table.SetOption("STRICT", "true")

	sql, err := builtin.RenderSQL("sqlite", table)
	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Equals, `CREATE TABLE IF NOT EXISTS "users" (
  "id" INTEGER PRIMARY KEY AUTOINCREMENT,
  "email" TEXT NOT NULL UNIQUE,
  "active" INTEGER DEFAULT 1,
  "status" TEXT CHECK (status IN ('active', 'inactive')),
  CONSTRAINT "ck_email" CHECK (length(email) > 3)
) STRICT;
`)
}

func TestRenderCreateTableWithStrictAndWithoutRowID(t *testing.T) {
	c := qt.New(t)

	table := ast.NewCreateTable("users").
		AddColumn(ast.NewColumn("id", "TEXT").SetPrimary())
	table.SetOption("STRICT", "true")
	table.SetOption("WITHOUT_ROWID", "true")

	sql, err := builtin.RenderSQL("sqlite", table)

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Equals, `CREATE TABLE "users" (
  "id" TEXT PRIMARY KEY
) STRICT, WITHOUT ROWID;
`)
}

func TestRenderColumnForeignKeyPreservesConstraintName(t *testing.T) {
	c := qt.New(t)

	table := ast.NewCreateTable("projects").
		AddColumn(ast.NewColumn("id", "INTEGER").SetPrimary()).
		AddColumn(ast.NewColumn("organization_id", "INTEGER").
			SetForeignKey("organizations", "id", "fk_projects_organization"))
	table.Columns[1].ForeignKey.OnDelete = "CASCADE"

	sql, err := builtin.RenderSQL("sqlite", table)

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Equals, `CREATE TABLE "projects" (
  "id" INTEGER PRIMARY KEY,
  "organization_id" INTEGER CONSTRAINT "fk_projects_organization" REFERENCES "organizations" ("id") ON DELETE CASCADE
);
`)
}

func TestRenderIndexes(t *testing.T) {
	c := qt.New(t)

	idx := ast.NewIndex("idx_users_email", "users", "email").
		SetUnique().
		SetIfNotExists()
	idx.Condition = "email IS NOT NULL"

	sql, err := builtin.RenderSQL("sqlite3", idx)
	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Equals, `CREATE UNIQUE INDEX IF NOT EXISTS "idx_users_email" ON "users" ("email") WHERE email IS NOT NULL;
`)

	drop := ast.NewDropIndex("idx_users_email").SetIfExists()
	sql, err = builtin.RenderSQL("sqlite", drop)
	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Equals, "DROP INDEX IF EXISTS \"idx_users_email\";\n")
}

func TestRenderAlterTableNativeSubset(t *testing.T) {
	c := qt.New(t)

	node := &ast.AlterTableNode{
		Name: "users",
		Operations: []ast.AlterOperation{
			&ast.AddColumnOperation{Column: ast.NewColumn("nickname", "TEXT")},
			&ast.RenameColumnOperation{OldName: "nickname", NewName: "display_name"},
		},
	}

	sql, err := builtin.RenderSQL("sqlite", node)
	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Equals, `ALTER TABLE "users" ADD COLUMN "nickname" TEXT;
ALTER TABLE "users" RENAME COLUMN "nickname" TO "display_name";
`)
}

func TestRenderAlterTableRebuildRequired(t *testing.T) {
	c := qt.New(t)

	node := &ast.AlterTableNode{
		Name:       "users",
		Operations: []ast.AlterOperation{&ast.ModifyColumnOperation{Column: ast.NewColumn("email", "TEXT")}},
	}

	_, err := builtin.RenderSQL("sqlite", node)
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err.Error(), qt.Contains, `sqlite: *ast.ModifyColumnOperation requires a table rebuild plan`)
}

func TestRenderReplaceTrigger(t *testing.T) {
	c := qt.New(t)

	trigger := ast.NewCreateTrigger("trg_users_ai", "users").
		SetTiming("AFTER").
		SetEvent("INSERT").
		SetBody("BEGIN UPDATE users SET email = NEW.email WHERE id = NEW.id; END;").
		SetReplace()

	sql, err := builtin.RenderSQL("sqlite", trigger)
	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Equals, `DROP TRIGGER IF EXISTS "trg_users_ai";
CREATE TRIGGER "trg_users_ai" AFTER INSERT ON "users" FOR EACH ROW BEGIN UPDATE users SET email = NEW.email WHERE id = NEW.id; END;
`)
}

func TestRenderStatementTriggerRejected(t *testing.T) {
	c := qt.New(t)

	trigger := ast.NewCreateTrigger("trg_users_ai", "users").
		SetTiming("AFTER").
		SetEvent("INSERT").
		SetForEach("STATEMENT").
		SetBody("BEGIN SELECT 1; END")

	_, err := builtin.RenderSQL("sqlite", trigger)
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err.Error(), qt.Contains, `sqlite: FOR EACH STATEMENT triggers are not supported`)
}

func TestRenderViewWithCheckRejected(t *testing.T) {
	c := qt.New(t)

	view := ast.NewCreateView("active_users").SetBody("SELECT id FROM users").SetWithCheck(true)

	_, err := builtin.RenderSQL("sqlite", view)
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err.Error(), qt.Contains, `sqlite: WITH CHECK OPTION views are not supported`)
}

func TestRenderAutoIncrementRequiresPrimaryKey(t *testing.T) {
	c := qt.New(t)

	table := ast.NewCreateTable("bad").
		AddColumn(ast.NewColumn("id", "INTEGER").SetAutoIncrement())

	_, err := builtin.RenderSQL("sqlite", table)
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err.Error(), qt.Contains, `render column id: unsupported feature: sqlite: AUTOINCREMENT requires an INTEGER PRIMARY KEY column`)
}

// SQLite has no boolean and stores what the affinity converts. Quoting every
// literal hid that for numbers -- `DEFAULT '7'` on an INTEGER-affinity column
// converts on the way in -- and did not hide it for booleans: `DEFAULT 'true'`
// stored the TEXT "true" on a column meant to hold 1.
//
// Measured by inserting a row into two databases built from one HCL document,
// one by the pinned Atlas community binary and one through ptah-compat:
//
//	pinned binary   active = 1        typeof = integer
//	ptah-compat     active = 'true'   typeof = text
//
// so `WHERE active = 1` matched a row in the first and none in the second
// (stokaro/ptah#2092).
func TestSQLiteRenderer_DefaultIsRenderedInTheFormItsAffinityTakes(t *testing.T) {
	tests := []struct {
		name       string
		columnType string
		value      string
		want       string
	}{
		{name: "a boolean on an integer column", columnType: "INTEGER", value: "true", want: "DEFAULT 1"},
		{name: "a false boolean", columnType: "INTEGER", value: "FALSE", want: "DEFAULT 0"},
		{name: "an integer", columnType: "INTEGER", value: "7", want: "DEFAULT 7"},
		{name: "a fraction on a real column", columnType: "REAL", value: "1.5", want: "DEFAULT 1.5"},
		{name: "a boolean on a numeric column", columnType: "NUMERIC", value: "true", want: "DEFAULT 1"},
		{
			// TEXT affinity is where the characters ARE the value.
			name: "a boolean word in a text column", columnType: "TEXT", value: "true", want: "DEFAULT 'true'",
		},
		{name: "a number in a text column", columnType: "TEXT", value: "7", want: "DEFAULT '7'"},
		{name: "a string", columnType: "TEXT", value: "hello", want: "DEFAULT 'hello'"},
		{
			// A blob column keeps its quotes for the same reason, and the
			// affinity of an empty declaration is BLOB.
			name: "a value on a blob column", columnType: "BLOB", value: "1", want: "DEFAULT '1'",
		},
		{
			name: "a value that only starts as a number", columnType: "INTEGER", value: "7 or 8",
			want: "DEFAULT '7 or 8'",
		},
		{
			name: "an already quoted literal is untouched", columnType: "INTEGER", value: "'1'",
			want: "DEFAULT '1'",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			table := ast.NewCreateTable("probe").
				AddColumn(ast.NewColumn("value", tt.columnType).SetDefault(tt.value))

			sql, err := builtin.RenderSQL("sqlite", table)

			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Contains, tt.want)
		})
	}
}

func TestRenderAutoIncrementIntegerTypes(t *testing.T) {
	for _, columnType := range []string{"INT", "BIGINT", "SMALLINT", "INTEGER", "BIGSERIAL"} {
		t.Run(columnType, func(t *testing.T) {
			c := qt.New(t)
			table := ast.NewCreateTable("items").AddColumn(ast.NewColumn("id", columnType).SetPrimary().SetAutoIncrement())
			sql, err := builtin.RenderSQL("sqlite", table)
			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Contains, `"id" INTEGER`)
			c.Assert(sql, qt.Contains, `PRIMARY KEY AUTOINCREMENT`)
		})
	}
}

func TestRenderAutoIncrementPreservesIntegerSpelling(t *testing.T) {
	c := qt.New(t)
	table := ast.NewCreateTable("items").AddColumn(ast.NewColumn("id", "integer").SetPrimary().SetAutoIncrement())
	sql, err := builtin.RenderSQL("sqlite", table)
	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, `"id" integer PRIMARY KEY AUTOINCREMENT`)
}

func TestRenderAutoIncrementRequiresInteger(t *testing.T) {
	for _, columnType := range []string{"TEXT", "BOOLEAN", "POINT"} {
		t.Run(columnType, func(t *testing.T) {
			c := qt.New(t)
			table := ast.NewCreateTable("bad").AddColumn(ast.NewColumn("id", columnType).SetPrimary().SetAutoIncrement())
			_, err := builtin.RenderSQL("sqlite", table)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err.Error(), qt.Contains, `AUTOINCREMENT requires an INTEGER PRIMARY KEY column`)
		})
	}
}

func TestRenderTriggerBlock(t *testing.T) {
	for _, dialect := range []string{"sqlite", "postgres"} {
		for _, test := range []struct{ name, body, want string }{
			{"no terminator", "DELETE FROM a WHERE id < 0", "BEGIN\nDELETE FROM a WHERE id < 0;\nEND;"},
			{"terminated", "DELETE FROM a WHERE id < 0;", "BEGIN\nDELETE FROM a WHERE id < 0;\nEND;"},
			{"comment", "DELETE FROM a -- end", "BEGIN\nDELETE FROM a; -- end\nEND;"},
			{"block", "BEGIN DELETE FROM a; END;", "BEGIN DELETE FROM a; END;"},
		} {
			t.Run(dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				sql, err := builtin.RenderSQL(dialect, ast.NewCreateTrigger("tr", "a").SetTiming("AFTER").SetEvent("INSERT").SetBody(test.body))
				c.Assert(err, qt.IsNil)
				c.Assert(sql, qt.Contains, test.want)
				c.Assert(sql, qt.Not(qt.Contains), "BEGIN\nBEGIN")
			})
		}
	}
}
