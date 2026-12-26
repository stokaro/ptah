package builtin_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
)

// TestGetOrderedCreateStatements_AnIndexKeyHeldAsText renders a key whose
// source holds its text, as an HCL `expr` does. YugabyteDB takes no HASH and no
// ASC inside the parentheses of an expression, so the text is read as the key.
func TestGetOrderedCreateStatements_AnIndexKeyHeldAsText(t *testing.T) {
	for _, test := range []struct{ dialect, text, want string }{
		{dialect: "yugabytedb", text: `"a" HASH`, want: `("a" HASH)`},
		{dialect: "yugabytedb", text: `(lower(a)) COLLATE "C" ASC`, want: `((lower(a)) COLLATE "C" ASC)`},
		{dialect: "postgres", text: `"a" COLLATE "C"`, want: `("a" COLLATE "C")`},
	} {
		t.Run(test.dialect+" "+test.text, func(t *testing.T) {
			c := qt.New(t)
			database := &schemamodel.Database{
				Tables:  []schemamodel.Table{{StructName: "T", Name: "t"}},
				Fields:  []schemamodel.Field{{StructName: "T", Name: "a", Type: "TEXT", Nullable: true}},
				Indexes: []schemamodel.Index{{StructName: "T", Name: "i", Fields: []string{test.text}, Parts: []schemamodel.IndexPart{{Expr: test.text}}}},
			}

			statements, err := builtin.GetOrderedCreateStatements(database, test.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(statements, qt.HasLen, 2)
			c.Assert(statements[1], qt.Contains, " "+test.want)
		})
	}
}
