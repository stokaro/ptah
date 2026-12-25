package goannotationexport_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/internal/goannotationexport"
)

// TestExportKeepsTheCharactersOfAnAnnotation exports text that Unicode NFC
// would change and removes the annotations that hold it. The HCL file then
// holds the only copy, so it has to hold the same characters: another
// spelling of a name is another table to the database.
func TestExportKeepsTheCharactersOfAnAnnotation(t *testing.T) {
	// The letters are written as escapes because an editor may write one
	// spelling as the other.
	tests := []struct {
		name       string
		annotation string
		want       string
	}{
		{name: "composed", annotation: "caf\u00e9", want: "caf\u00e9"},
		{name: "decomposed", annotation: "cafe\u0301", want: "cafe\u0301"},
		{name: "decomposed and escaped", annotation: `cafe\u0301`, want: "cafe\u0301"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := c.TempDir()
			model := filepath.Join(dir, "models.go")
			c.Assert(os.WriteFile(model, []byte(`package models

//ptah:schema:table name="`+test.annotation+`_items" comment="A `+test.annotation+`"
type Item struct {
	//ptah:schema:field name="id" type="BIGINT" primary="true"
	ID int64
	//ptah:schema:field name="`+test.annotation+`" type="TEXT" default="`+test.annotation+`"
	Note string
}
`), 0o600), qt.IsNil)
			out := filepath.Join(c.TempDir(), "schema.hcl")

			result, err := goannotationexport.Export(t.Context(), goannotationexport.Options{
				HCL:         builtintest.Runtime().HCL(),
				Annotations: builtintest.Annotations(),
				RootDir:     dir,
				OutputPath:  out,
				Cleanup:     true,
			})

			c.Assert(err, qt.IsNil)
			c.Assert(result.Diagnostics, qt.HasLen, 0)
			c.Assert(result.RemovedLines, qt.Equals, 3)
			exported, err := os.ReadFile(out)
			c.Assert(err, qt.IsNil)
			c.Assert(string(exported), qt.Contains, `table "`+test.want+`_items" {`)
			c.Assert(string(exported), qt.Contains, `comment = "A `+test.want+`"`)
			c.Assert(string(exported), qt.Contains, `column "`+test.want+`" {`)
			c.Assert(string(exported), qt.Contains, `default = "`+test.want+`"`)
		})
	}
}
