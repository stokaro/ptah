//go:build integration

package dbschema_test

import (
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// YugabyteDB reads a continued string and a U&'...' string by PostgreSQL's
// rules. Each spelling is applied by the server, the stored text is read back,
// and the document read with the YugabyteDB dialect then compares clean
// against it. Read without the continued and Unicode strings of the dialect's
// descriptor, each document is refused.
func TestYugabyteLiveStringConstantSpellingsCompareClean(t *testing.T) {
	tests := []struct {
		name     string
		spelling string
		want     string
	}{
		{name: "a continued string", spelling: "'first part, '\n'second part'", want: "first part, second part"},
		{name: "a line comment in the gap", spelling: "'a'  -- note\n  'b'", want: "ab"},
		{name: "a continued escape string", spelling: "E'a\\t'\n'b\\t'", want: "a\tb\t"},
		{name: "a Unicode escape string", spelling: `U&'d\0061t\+000061 \\'`, want: `data \`},
		{name: "a continued Unicode escape string", spelling: "U&'d\\0061'\n'\\0074a'", want: "data"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn, schemaName := newDocumentSchema(c, dbtarget.YugabyteDB)
			_, err := conn.ExecContext(c.Context(), fmt.Sprintf(stringConstantFormsDocument, schemaName, test.spelling))
			c.Assert(err, qt.IsNil)
			c.Assert(storedStringConstants(c, conn, schemaName), qt.DeepEquals, []string{test.want, test.want, test.want})

			c.Assert(planDocument(c, conn, schemaName, map[string]string{
				"schema.sql": fmt.Sprintf(stringConstantFormsDocument, "%[1]s", test.spelling),
			}), qt.HasLen, 0)
		})
	}
}
