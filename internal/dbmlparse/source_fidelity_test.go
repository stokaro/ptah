package dbmlparse_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbmlparse"
)

func TestParse_DefaultDistinguishesNullFromLiteral_HappyPath(t *testing.T) {
	c := qt.New(t)
	document := "Table t {\n  a int [default: null]\n  b text [default: NuLl]\n  c text [default: 'null']\n}\n"

	db, err := dbmlparse.Parse(document, dbmlparse.Options{})

	c.Assert(err, qt.IsNil)
	c.Assert(db.Fields, qt.HasLen, 3)
	c.Assert(db.Fields[0].DefaultSet, qt.IsFalse)
	c.Assert(db.Fields[0].DefaultExpr, qt.Equals, "")
	c.Assert(db.Fields[1].DefaultSet, qt.IsFalse)
	c.Assert(db.Fields[1].DefaultExpr, qt.Equals, "")
	c.Assert(db.Fields[2].DefaultSet, qt.IsTrue)
	c.Assert(db.Fields[2].Default, qt.Equals, "null")
}

func TestParse_RefusesMalformedTriviaAndDeclarations_FailurePath(t *testing.T) {
	tests := []struct {
		name, start, wantErr string
	}{
		{name: "unclosed comment", start: "  /* pending", wantErr: `schema\.dbml:2:3: unterminated block comment`},
		{name: "missing project block", start: "Project shop", wantErr: `schema\.dbml:2:1: project requires a block`},
		{name: "missing table group block", start: "TableGroup g", wantErr: `schema\.dbml:2:1: tablegroup requires a block`},
		{name: "missing note block", start: "Note: 'hello'", wantErr: `schema\.dbml:2:1: note requires a block`},
		{name: "missing records block", start: "Records users(id)", wantErr: `schema\.dbml:2:1: records requires a block`},
		{name: "unclosed records columns", start: "Records users(id", wantErr: `schema\.dbml:2:1: records requires a block.*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			document := "Table users { id int }\n" + test.start + "\nTable posts { id int }\n"

			db, err := dbmlparse.Parse(document, dbmlparse.Options{File: "schema.dbml"})

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(db, qt.IsNil)
		})
	}
}

func TestParse_CompleteTriviaAndDeclarationsKeepFollowingTables_HappyPath(t *testing.T) {
	c := qt.New(t)
	document := `Table users { id int }
	/* pending */
	Project shop { Note: 'overview' }
	TableGroup g [color: #ABCDEF] { users }
	Note note1 { 'hello' }
	Records users(id) { (1) }
	Table posts { id int }
	`

	db, err := dbmlparse.Parse(document, dbmlparse.Options{})

	c.Assert(err, qt.IsNil)
	c.Assert(db.Tables, qt.HasLen, 2)
	c.Assert(db.Tables[0].Name, qt.Equals, "users")
	c.Assert(db.Tables[1].Name, qt.Equals, "posts")
}
