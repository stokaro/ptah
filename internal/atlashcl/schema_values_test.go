package atlashcl_test

import (
	"fmt"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlashcl"
	"ptah.run/internal/builtintest"
)

func TestConditionalColumnUsesDocumentValues(t *testing.T) {
	rows := []struct {
		name, declarations, condition, column string
		vars                                  []string
	}{
		{"override", "variable \"flag\" {\n  type = bool\n  default = true\n}", "var.flag", "b", []string{"flag=false"}},
		{"required variable", `variable "flag" { type = bool }`, "var.flag", "a", []string{"flag=true"}},
		{"local", `locals { flag = false }`, "local.flag", "b", nil},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			document := row.declarations + fmt.Sprintf(`
table "t" {
  column "a" { type = int }
  column "b" { type = int }
  index "i" {
    on { column = %s ? column.a : column.b }
  }
}`, row.condition)
			db, err := atlashcl.ParseWithOptions(t.Context(), []byte(document), "schema.hcl", atlashcl.Options{
				HCL: builtintest.Runtime().HCL(), Vars: row.vars,
			})
			c.Assert(err, qt.IsNil)
			c.Assert(db.Indexes, qt.HasLen, 1)
			c.Assert(db.Indexes[0].Parts, qt.HasLen, 1)
			c.Assert(db.Indexes[0].Parts[0].Name, qt.Equals, row.column)
		})
	}
}

func TestSchemaValueExpressionsDoNotBecomeSourceText(t *testing.T) {
	rows := []struct{ name, expr, want string }{
		{"conditional number", `"a" == "a" ? 1 : 2`, "1"},
		{"parenthesized arithmetic", `(1 + 2) * 3`, "9"},
		{"boolean operator", `!false`, "true"},
		{"conditional string", `length([]) == 0 ? "none" : replace("a-b", "-", "_")`, "none"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			db, err := atlashcl.Parse(t.Context(), []byte(schemaValueExpressionDocument(row.expr)), "schema.hcl")
			c.Assert(err, qt.IsNil)
			c.Assert(db.Fields, qt.HasLen, 1)
			c.Assert(db.Fields[0].DefaultSet, qt.IsTrue)
			c.Assert(db.Fields[0].Default, qt.Equals, row.want)
		})
	}
}

func TestSchemaValueExpressionRefusesEvaluationErrors(t *testing.T) {
	rows := []struct{ name, expr, diagnostic string }{
		{"template", `"x_${vars.x}"`, `There is no variable named "vars"`},
		{"schema reference in a template", `"${table.users.name}"`, `There is no variable named "table"`},
		{"conditional", `missing.flag ? "a" : "b"`, `There is no variable named "missing"`},
		{"operator", `missing.value + 1`, `There is no variable named "missing"`},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			db, err := atlashcl.Parse(t.Context(), []byte(schemaValueExpressionDocument(row.expr)), "schema.hcl")
			c.Assert(err, qt.IsNotNil)
			c.Assert(err.Error(), qt.Contains, "schema.hcl:5,")
			c.Assert(err.Error(), qt.Contains, row.diagnostic)
			c.Assert(db, qt.IsNil)
		})
	}
}

func schemaValueExpressionDocument(expression string) string {
	return fmt.Sprintf(`
table "t" {
  column "c" {
    type = text
    default = %s
  }
}`, expression)
}

func TestSchemaTextReadersPreserveEvaluationErrors(t *testing.T) {
	rows := []struct{ name, document string }{
		{"check condition", `
table "t" {
  column "a" { type = int }
  check "minimum" { expr = "a > ${missing.min}" }
}`},
		{"view body", `view "v" { as = "SELECT ${missing.value}" }`},
		{"schema reference", `table "t" { schema = "app_${missing.name}" }`},
		{"raw attribute", `
table "t" {
  column "a" { type = int }
  index "i" {
    on {
      column = column.a
      prefix = missing.length + 1
    }
  }
}`},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			db, err := atlashcl.Parse(t.Context(), []byte(row.document), "schema.hcl")
			c.Assert(err, qt.ErrorMatches, `(?s).*schema\.hcl:.*There is no variable named "missing".*`)
			c.Assert(db, qt.IsNil)
		})
	}
}

func TestSchemaAttributeUsesResolvedString(t *testing.T) {
	c := qt.New(t)
	db, err := atlashcl.Parse(t.Context(), []byte(`
locals { tenant = "acme" }
table "t" {
  schema = "app_${local.tenant}"
  column "a" { type = int }
}`), "schema.hcl")
	c.Assert(err, qt.IsNil)
	c.Assert(db.Tables, qt.HasLen, 1)
	c.Assert(db.Tables[0].Schema, qt.Equals, "app_acme")
}

func TestNullSchemaBooleansUseTheAbsentValue(t *testing.T) {
	rows := []struct{ name, expr string }{
		{"literal", "null"}, {"variable", "var.flag"}, {"local", "local.flag"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			document := fmt.Sprintf(`
variable "flag" {
  type = bool
  default = null
}
locals { flag = var.flag }
table "t" {
  strict = %[1]s
  column "a" { type = int }
  index "i" {
    unique = true
    nulls_distinct = %[1]s
    on {
      column = column.a
      desc = %[1]s
    }
  }
}
role "r" { inherit = %[1]s }
`, row.expr)
			db, err := atlashcl.Parse(t.Context(), []byte(document), "schema.hcl")
			c.Assert(err, qt.IsNil)
			c.Assert(db.Indexes, qt.HasLen, 1)
			c.Assert(db.Indexes[0].NullsDistinct, qt.IsNil)
			c.Assert(db.Indexes[0].Parts, qt.HasLen, 1)
			c.Assert(db.Indexes[0].Parts[0].Desc, qt.IsFalse)
			c.Assert(db.Roles, qt.HasLen, 1)
			c.Assert(db.Roles[0].Inherit, qt.IsTrue)
		})
	}
}

func TestSchemaTypeSpelling(t *testing.T) {
	rows := []struct{ dialect, declared, want string }{
		{"postgres", `character_varying(10)`, "character varying(10)"},
		{"postgres", `double_precision`, "double precision"},
		{"postgres", `bit_varying(4)`, "bit varying(4)"},
		{"postgres", `second(1)`, "interval second(1)"},
		{"postgres", `day_to_second(4)`, "interval day to second(4)"},
		{"postgres", `sql("double_precision")`, "double_precision"},
		{"postgres", `lower("INT")`, "int"},
		{"yugabytedb", `character_varying(10)`, "character varying(10)"},
		{"sqlite", `character_varying(12)`, "character varying(12)"},
		{"sqlite", `double_precision`, "double precision"},
		{"clickhouse", `Enum("a", "O'Reilly")`, "Enum('a', 'O''Reilly')"},
		{"clickhouse", `DateTime64(3, "UTC")`, "DateTime64(3, 'UTC')"},
		{"clickhouse", `Nullable(DateTime64(3, "UTC"))`, "Nullable(DateTime64(3, 'UTC'))"},
		{"clickhouse", `sql("DateTime64(3, 'UTC')")`, "DateTime64(3, 'UTC')"},
	}
	for _, row := range rows {
		t.Run(row.dialect+"/"+row.declared, func(t *testing.T) {
			c := qt.New(t)
			document := fmt.Sprintf("table \"t\" {\n  column \"c\" { type = %s }\n}", row.declared)
			db, err := atlashcl.ParseWithOptions(t.Context(), []byte(document), "schema.hcl", atlashcl.Options{
				HCL: builtintest.Runtime().HCL(), Dialect: row.dialect,
			})
			c.Assert(err, qt.IsNil)
			c.Assert(db.Fields, qt.HasLen, 1)
			c.Assert(db.Fields[0].Type, qt.Equals, row.want)
		})
	}
}

func TestClickHouseSchemaTypeStringsRender(t *testing.T) {
	c := qt.New(t)
	db, err := atlashcl.ParseWithOptions(t.Context(), []byte(`
table "t" {
  column "id" { type = int }
  column "s" { type = Enum("a", "O'Reilly") }
  column "g" { type = DateTime64(3, "UTC") }
  primary_key { columns = [column.id] }
}`), "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL(), Dialect: "clickhouse"})
	c.Assert(err, qt.IsNil)
	sql := strings.Join(renderStatements(c, db, "clickhouse"), "\n")
	c.Assert(sql, qt.Contains, "Enum('a', 'O''Reilly')")
	c.Assert(sql, qt.Contains, "DateTime64(3, 'UTC')")
}
