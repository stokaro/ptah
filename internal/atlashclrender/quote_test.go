package atlashclrender_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/atlashclrender"
	"ptah.run/internal/builtintest"
)

// textDatabase is one table called name, whose comment is comment.
func textDatabase(name, comment string) *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: name, Comment: comment}},
		Fields: []schemamodel.Field{{StructName: "T", Name: "id", Type: "int"}},
	}
}

// TestRender_Text_HappyPath writes text and reads it back. The file holds the
// same characters, also where Unicode NFC has another spelling for them.
func TestRender_Text_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		text    string
		written string
	}{
		{name: "composed", text: "caf\u00e9", written: "\"caf\u00e9\""},
		{name: "decomposed", text: "cafe\u0301", written: "\"cafe\u0301\""},
		{name: "a letter that stands for another", text: "\u212b", written: "\"\u212b\""},
		{name: "the characters HCL escapes", text: "e\u0301 \"x\" \\ ${y} %{z}\n\t", written: "\"e\u0301 \\\"x\\\" \\\\ $${y} %%{z}\\n\\t\""},
		{name: "a character no terminal shows", text: "e\u0301\u200b\U000e0001", written: "\"e\u0301\\U0000200b\\U000e0001\""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			owners := builtintest.Runtime().HCL()

			result, err := atlashclrender.Render(textDatabase(test.text, test.text), atlashclrender.Options{HCL: owners})

			c.Assert(err, qt.IsNil)
			c.Assert(result.Diagnostics, qt.HasLen, 0)
			c.Assert(string(result.Data), qt.Contains, "table "+test.written+" {")
			c.Assert(string(result.Data), qt.Contains, "comment = "+test.written)
			read, err := atlashcl.ParseWithOptions(c.Context(), result.Data, "schema.hcl", atlashcl.Options{HCL: owners})
			c.Assert(err, qt.IsNil)
			c.Assert(read.Tables, qt.HasLen, 1)
			c.Assert(read.Tables[0].Name, qt.Equals, test.text)
			c.Assert(read.Tables[0].Comment, qt.Equals, test.text)
		})
	}
}

// TestRender_NameThatIsNotUTF8_FailurePath renders names an HCL file cannot
// hold. A file with another name asks for the real object to be dropped.
func TestRender_NameThatIsNotUTF8_FailurePath(t *testing.T) {
	column := textDatabase("users", "")
	column.Fields[0].Name = "caf\xe9"
	tests := []struct {
		name string
		db   *schemamodel.Database
		want string
	}{
		{name: "table", db: textDatabase("caf\xe9", ""), want: `the name of "table \\"caf\\xe9\\"" is not UTF-8 text, which Atlas HCL cannot represent`},
		{name: "column", db: column, want: `the name of "table \\"users\\" column \\"caf\\xe9\\"" is not UTF-8 text, which Atlas HCL cannot represent`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result, err := atlashclrender.Render(test.db, atlashclrender.Options{HCL: builtintest.Runtime().HCL()})

			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(result.Data, qt.HasLen, 0)
		})
	}
}

// TestRender_ReportsAValueThatIsNotUTF8 renders a comment an HCL file cannot
// hold. No object is lost by it, so the file is written and the loss reported.
func TestRender_ReportsAValueThatIsNotUTF8(t *testing.T) {
	c := qt.New(t)

	result, err := atlashclrender.Render(textDatabase("users", "caf\xe9"), atlashclrender.Options{HCL: builtintest.Runtime().HCL()})

	c.Assert(err, qt.IsNil)
	c.Assert(string(result.Data), qt.Contains, "comment = \"caf\ufffd\"")
	c.Assert(result.Diagnostics, qt.DeepEquals, []atlashclrender.Diagnostic{{
		Severity: atlashclrender.SeverityWarning,
		Path:     `table "users"`,
		Message:  "the value of comment is not UTF-8 text, which Atlas HCL cannot represent; U+FFFD stands in place of the bytes that are not",
	}})
}
