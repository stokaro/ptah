package atlashcl_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/hclext"
	"ptah.run/internal/atlashcl"
)

// viewColumnDocument renders a table and a view-like block carrying the given
// body and nested lines.
func viewColumnDocument(blockType, body, nested string) []byte {
	return []byte(`
schema "public" {}

table "t" {
  schema = schema.public
  column "id" {
    type = int
    null = true
  }
  column "label" {
    type = text
    null = true
  }
}

` + blockType + ` "v" {
  schema = schema.public
  as     = "` + body + `"
  ` + nested + `
}
`)
}

// TestParseViewColumnsKeepTheirName_HappyPath pins the spelling of a label the
// server would fold or could not read bare. A block's label is the column's
// name, so the alias is quoted the way the target dialect quotes a name. In
// another spelling the server refuses the view, reads a string, or stores a
// name that never compares equal to the declaration.
func TestParseViewColumnsKeepTheirName_HappyPath(t *testing.T) {
	for _, test := range []struct{ dialect, label, want string }{
		{dialect: "postgres", label: "UserId", want: `"UserId"`},
		{dialect: "mysql", label: "UserId", want: "`UserId`"},
		{dialect: "mariadb", label: "user id", want: "`user id`"},
		{dialect: "clickhouse", label: "UserId", want: "`UserId`"},
		{dialect: "sqlserver", label: "UserId", want: "[UserId]"},
		{dialect: "sqlite", label: "UserId", want: `"UserId"`},
		{dialect: "oracle", label: "UserId", want: "UserId"},
		{dialect: "mysql", label: "user_id", want: "user_id"},
		{dialect: "", label: "UserId", want: `"UserId"`},
	} {
		t.Run(test.dialect+" "+test.label, func(t *testing.T) {
			c := qt.New(t)

			db, err := atlashcl.ParseWithOptions(t.Context(), viewColumnDocument("view", "SELECT 1 UNION ALL SELECT 2",
				"column \""+test.label+"\" {\n  }"), "schema.hcl", atlashcl.Options{Dialect: test.dialect, HCL: hclext.None()})

			c.Assert(err, qt.IsNil)
			c.Assert(db.Views, qt.HasLen, 1)
			c.Assert(db.Views[0].Body, qt.Equals, "SELECT 1 AS "+test.want+" UNION ALL SELECT 2")
		})
	}
}

// TestParseViewColumnsNameTheOutput_HappyPath pins that a view's `column`
// blocks name the columns it returns.
//
// PostgreSQL accepts `CREATE VIEW v (a, b) AS SELECT x, y` and stores `SELECT x
// AS a, y AS b`, which is what pg_get_viewdef reports and what a reader hands
// the comparison. Rendering the alias list would never match the view's own
// catalog row, so the declaration is rewritten into the spelling the catalog
// keeps: the two statements create one view (stokaro/ptah#3172).
func TestParseViewColumnsNameTheOutput_HappyPath(t *testing.T) {
	rows := []struct {
		name      string
		blockType string
	}{
		{name: "view", blockType: "view"},
		{name: "materialized", blockType: "materialized"},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			db, err := atlashcl.Parse(t.Context(), viewColumnDocument(
				row.blockType,
				"SELECT id, label FROM t",
				"column \"ident\" {\n  }\n  column \"name\" {\n  }",
			), "schema.hcl")

			c.Assert(err, qt.IsNil)
			sql := strings.Join(renderStatements(c, db, "postgres"), "\n")
			c.Assert(sql, qt.Contains, "SELECT id AS ident, label AS name FROM t")
			// The alias list is not rendered: the server would fold it into the
			// body anyway, and the comparison reads the body.
			c.Assert(sql, qt.Not(qt.Contains), `"v" (ident, name)`)
		})
	}
}

// TestParseViewWithoutColumnsIsUnchanged_HappyPath is the control.
//
// A view that declares no columns must render the body byte for byte as its
// author wrote it, or reading the blocks would have been bought by rewriting
// every view that does not use them.
func TestParseViewWithoutColumnsIsUnchanged_HappyPath(t *testing.T) {
	c := qt.New(t)

	db, err := atlashcl.Parse(t.Context(), viewColumnDocument("view", "SELECT id, label FROM t", ""), "schema.hcl")

	c.Assert(err, qt.IsNil)
	c.Assert(db.Views, qt.HasLen, 1)
	c.Assert(db.Views[0].Body, qt.Equals, "SELECT id, label FROM t")
}

// TestParseViewColumns_FailurePath pins what is refused rather than rewritten.
//
// A wrong split gives the author's columns the wrong names, and the view the
// server ends up holding is the one nobody declared, which no diagnostic
// downstream could report.
func TestParseViewColumns_FailurePath(t *testing.T) {
	rows := []struct {
		name   string
		body   string
		nested string
		want   string
	}{
		{
			name:   "a type the server derives",
			body:   "SELECT id FROM t",
			nested: "column \"ident\" {\n    type = int\n  }",
			want:   `unsupported view column attribute "type"`,
		},
		{
			name:   "more select items than columns",
			body:   "SELECT id, label FROM t",
			nested: "column \"ident\" {\n  }",
			want:   `2 select items for 1 declared columns`,
		},
		{
			name:   "fewer select items than columns",
			body:   "SELECT id FROM t",
			nested: "column \"a\" {\n  }\n  column \"b\" {\n  }",
			want:   `1 select items for 2 declared columns`,
		},
		{
			name:   "a star nobody can count",
			body:   "SELECT * FROM t",
			nested: "column \"a\" {\n  }\n  column \"b\" {\n  }",
			want:   `1 select items for 2 declared columns`,
		},
		{
			name:   "a column with no name label",
			body:   "SELECT id FROM t",
			nested: "column {\n  }",
			want:   `column requires one name label`,
		},
		{
			name:   "a block nested in a column",
			body:   "SELECT id FROM t",
			nested: "column \"ident\" {\n    zzz_nonsense {\n    }\n  }",
			want:   `unsupported view column block "zzz_nonsense"`,
		},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			db, err := atlashcl.Parse(t.Context(), viewColumnDocument("view", row.body, row.nested), "schema.hcl")

			c.Assert(err, qt.ErrorMatches, `(?s).*`+row.want+`.*`)
			c.Assert(db, qt.IsNil)
		})
	}
}
