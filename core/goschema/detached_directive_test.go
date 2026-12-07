package goschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/annotation"
	"ptah.run/core/goschema"
	"ptah.run/core/ptaherr"
)

// detachedPlace is the part of the refusal of a directive inside a struct that
// says why no field owns it.
const detachedPlace = `inside struct User, where no field owns it \(a blank line between a comment and ` +
	`the field below it leaves the comment to no field\)`

// TestParseSourceDetachedDirective_FailurePath refuses a directive written in
// a comment no struct and no field owns. Skipped, it declared nothing: a
// trigger or an index written there was left out of the model, and a plan
// against a database that held the object dropped it (stokaro/ptah#7192). The
// refusal names the directive, its file and line, and where it belongs.
func TestParseSourceDetachedDirective_FailurePath(t *testing.T) {
	tests := []struct {
		name      string
		source    string
		directive string
		line      int
		wantErr   string
	}{
		{
			name: "a trigger a blank line separates from the field below it",
			source: "package test\n\n//ptah:schema:table name=\"users\"\ntype User struct {\n" +
				"\t//ptah:schema:trigger name=\"g\" table=\"users\" timing=\"after\" event=\"update\" body=\"BEGIN SELECT 1; END\"\n\n" +
				"\t//ptah:schema:field name=\"id\" type=\"INTEGER\" primary=\"true\"\n\tID int\n}\n",
			directive: "ptah:schema:trigger",
			line:      5,
			wantErr: `annotation directive "//ptah:schema:trigger" at schema\.go:5 is in a comment ` + detachedPlace +
				`, and is not read there; write it in a struct's doc comment`,
		},
		{
			name: "an index after the struct's closing brace",
			source: "package test\n\n//ptah:schema:table name=\"users\"\ntype User struct {\n" +
				"\t//ptah:schema:field name=\"id\" type=\"INTEGER\" primary=\"true\"\n\tID int\n}\n\n" +
				"//ptah:schema:index table=\"users\" name=\"idx_users_id\" fields=\"id\"\n",
			directive: "ptah:schema:index",
			line:      9,
			wantErr: `annotation directive "//ptah:schema:index" at schema\.go:9 is in a comment outside any struct, ` +
				`and is not read there; write it in a struct's doc comment or on a struct field`,
		},
		{
			name: "an index on a variable",
			source: "package test\n\n//ptah:schema:table name=\"users\"\ntype User struct {\n" +
				"\t//ptah:schema:field name=\"id\" type=\"INTEGER\" primary=\"true\"\n\tID int\n}\n\n" +
				"//ptah:schema:index table=\"users\" name=\"idx_users_id\" fields=\"id\"\nvar _ = User{}\n",
			directive: "ptah:schema:index",
			line:      9,
			wantErr: `annotation directive "//ptah:schema:index" at schema\.go:9 is in a comment outside any struct, ` +
				`and is not read there; write it in a struct's doc comment or on a struct field`,
		},
		{
			name: "a field directive after the field on its line",
			source: "package test\n\n//ptah:schema:table name=\"users\"\ntype User struct {\n" +
				"\t//ptah:schema:field name=\"id\" type=\"INTEGER\" primary=\"true\"\n\tID int\n" +
				"\tName string //ptah:schema:field name=\"name\" type=\"TEXT\"\n}\n",
			directive: "ptah:schema:field",
			line:      7,
			wantErr: `annotation directive "//ptah:schema:field" at schema\.go:7 is in a comment ` + detachedPlace +
				`, and is not read there; write it on a struct field`,
		},
		{
			name: "a field directive in a struct nested in a field",
			source: "package test\n\n//ptah:schema:table name=\"users\"\ntype User struct {\n" +
				"\t//ptah:schema:field name=\"id\" type=\"INTEGER\" primary=\"true\"\n\tID int\n" +
				"\tAddress struct {\n\t\t//ptah:schema:field name=\"street\" type=\"TEXT\"\n\t\tStreet string\n\t}\n}\n",
			directive: "ptah:schema:field",
			line:      8,
			wantErr: `annotation directive "//ptah:schema:field" at schema\.go:8 is in a comment ` + detachedPlace +
				`, and is not read there; write it on a struct field`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, err := goschema.ParseSource(annotation.None(), "schema.go", test.source)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrMisplacedDirective)
			var parseErr *ptaherr.ParseError
			c.Assert(err, qt.ErrorAs, &parseErr)
			c.Assert(parseErr.Directive, qt.Equals, test.directive)
			c.Assert(parseErr.Line, qt.Equals, test.line)
			c.Assert(database.Tables, qt.HasLen, 0)
		})
	}
}

// TestParseSourceDetachedDirective_HappyPath reads the directives a file-level
// comment may carry, and the trigger and the index written where they are
// read: in the struct's doc comment and on the field.
func TestParseSourceDetachedDirective_HappyPath(t *testing.T) {
	c := qt.New(t)
	source := "package test\n\n" +
		"//ptah:schema:table name=\"users\"\n" +
		"//ptah:schema:trigger name=\"g\" table=\"users\" timing=\"after\" event=\"update\" body=\"BEGIN SELECT 1; END\"\n" +
		"type User struct {\n" +
		"\t//ptah:schema:field name=\"id\" type=\"INTEGER\" primary=\"true\"\n" +
		"\t//ptah:schema:index name=\"idx_users_id\" fields=\"id\"\n\tID int\n}\n\n" +
		"//ptah:schema:rls:enable table=\"users\"\n"

	database, err := goschema.ParseSource(annotation.None(), "schema.go", source)

	c.Assert(err, qt.IsNil)
	c.Assert(database.Triggers, qt.HasLen, 1)
	c.Assert(database.Indexes, qt.HasLen, 1)
	c.Assert(database.RLSEnabledTables, qt.HasLen, 1)
}
