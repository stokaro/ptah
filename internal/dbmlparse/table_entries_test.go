package dbmlparse_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/dbmlparse"
)

func TestTableEntries_HappyPath(t *testing.T) {
	c := qt.New(t)
	const document = `Enum app.st { ready [note: 'ready for use'] }
Table t [headercolor: #3498DB, note: 'all users'] {
 note text
 indexes app.st
 checks enum('a','b')
 Indexes {
  ` + "`" + `lower(note)` + "`" + ` [unique]
  (indexes, ` + "`" + `lower(note)` + "`" + `)
 }
}`
	var messages []string
	db, err := dbmlparse.Parse(document, dbmlparse.Options{File: "s.dbml", OnDiagnostic: func(msg string) { messages = append(messages, msg) }})
	c.Assert(err, qt.IsNil)
	c.Assert(db.Tables[0].Comment, qt.Equals, "all users")
	c.Assert(db.Fields, qt.HasLen, 3)
	c.Assert(db.Fields[0].Name, qt.Equals, "note")
	c.Assert(db.Fields[1].Type, qt.Equals, "app.st")
	c.Assert(db.Fields[2].Type, qt.Equals, "enum('a','b')")
	c.Assert(db.Indexes, qt.HasLen, 2)
	c.Assert(db.Indexes[0].Unique, qt.IsTrue)
	c.Assert(db.Indexes[0].Parts, qt.DeepEquals, []schemamodel.IndexPart{{Expr: "lower(note)"}})
	c.Assert(db.Indexes[1].Parts, qt.DeepEquals, []schemamodel.IndexPart{{Name: "indexes"}, {Expr: "lower(note)"}})
	c.Assert(messages, qt.HasLen, 2)
	c.Assert(messages[0], qt.Contains, "note")
	c.Assert(messages[1], qt.Contains, "headercolor")
}

func TestTableEntries_FailurePath(t *testing.T) {
	tests := []struct{ name, document, want string }{
		{"table setting", "Table t [bogus: x] { n int }", `unsupported table setting "bogus"`},
		{"enum setting", "Enum st { a [bogus: 1] }", `unsupported enum value setting "bogus"`},
		{"partial", "TablePartial base { n int } Table t { ~base }", "TablePartial"},
		{"partial use", "Table t { ~base }", "TablePartial"},
		{"expression primary key", "Table t { n int Indexes { `abs(n)` [pk] } }", "primary key"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db, err := dbmlparse.Parse(test.document, dbmlparse.Options{File: "table.dbml"})
			c.Assert(err, qt.IsNotNil)
			c.Assert(err.Error(), qt.Contains, test.want)
			c.Assert(db, qt.IsNil)
		})
	}
}
