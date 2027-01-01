package goschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/goschema"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/builtintest"
)

// TestParseSource_AnObjectWithoutAName_FailurePath holds the directives whose
// object has no identity without a name. Rendered, each is an object named "".
func TestParseSource_AnObjectWithoutAName_FailurePath(t *testing.T) {
	tests := []struct {
		name       string
		annotation string
		directive  string
	}{
		{name: "an index", annotation: `//ptah:schema:index fields="id"`, directive: "ptah:schema:index"},
		{name: "an index with a blank name", annotation: `//ptah:schema:index name=" " fields="id"`, directive: "ptah:schema:index"},
		{name: "a function", annotation: `//ptah:schema:function returns="int" language="sql" body="select 1"`, directive: "ptah:schema:function"},
		{name: "a procedure", annotation: `//ptah:schema:procedure language="sql" body="select 1"`, directive: "ptah:schema:procedure"},
		{name: "a role", annotation: `//ptah:schema:role login`, directive: "ptah:schema:role"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, err := goschema.ParseSource(builtintest.Annotations(), "models.go", "package models\n\n"+test.annotation+"\ntype User struct{}\n")

			var refusal *ptaherr.ParseError
			c.Assert(err, qt.ErrorAs, &refusal)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrMissingRequiredAttribute)
			c.Assert(refusal.File, qt.Equals, "models.go")
			c.Assert(refusal.Line, qt.Equals, 3)
			c.Assert(refusal.Directive, qt.Equals, test.directive)
			c.Assert(refusal.Attribute, qt.Equals, "name")
			c.Assert(refusal.Error(), qt.Equals, `missing required annotation attribute "name" on //`+test.directive+` at User`)
		})
	}
}

// TestParseSource_AnUnusableAttributeValue_FailurePath holds list items that
// name no column, which render as an empty identifier, and identity options
// that are no integer, which render as they are written.
func TestParseSource_AnUnusableAttributeValue_FailurePath(t *testing.T) {
	tests := []struct {
		name       string
		annotation string
		directive  string
		attribute  string
		message    string
	}{
		{
			name: "an empty item in the columns of a constraint", annotation: `//ptah:schema:constraint name="u" type="UNIQUE" columns="id,,b"`,
			directive: "ptah:schema:constraint", attribute: "columns",
			message: `invalid column list for "columns" on //ptah:schema:constraint at User: column 2 is empty; expected non-empty comma-separated column names`,
		},
		{
			name: "a comma after the last column of a constraint", annotation: `//ptah:schema:constraint name="p" type="PRIMARY KEY" columns="id, "`,
			directive: "ptah:schema:constraint", attribute: "columns",
			message: `invalid column list for "columns" on //ptah:schema:constraint at User: column 2 is empty; expected non-empty comma-separated column names`,
		},
		{
			name: "an empty item in the fields of an index", annotation: `//ptah:schema:index name="ix" fields="id,,b"`,
			directive: "ptah:schema:index", attribute: "fields",
			message: `invalid "fields" value "id,,b" on //ptah:schema:index at User: empty or incomplete index field 2`,
		},
		{
			name: "an empty item in the columns of an index", annotation: `//ptah:schema:index name="ix" columns="id,"`,
			directive: "ptah:schema:index", attribute: "columns",
			message: `invalid "columns" value "id," on //ptah:schema:index at User: empty or incomplete index field 2`,
		},
		{
			name: "an identity start", annotation: `//ptah:schema:field name="b" type="INTEGER" identity_start="abc"`,
			directive: "ptah:schema:field", attribute: "identity_start",
			message: `invalid integer value "abc" for "identity_start" on //ptah:schema:field at User.B`,
		},
		{
			name: "an identity increment", annotation: `//ptah:schema:field name="b" type="INTEGER" identity_start="5" identity_increment="-"`,
			directive: "ptah:schema:field", attribute: "identity_increment",
			message: `invalid integer value "-" for "identity_increment" on //ptah:schema:field at User.B`,
		},
		{
			name: "a blank identity start", annotation: `//ptah:schema:field name="b" type="INTEGER" identity_start=" "`,
			directive: "ptah:schema:field", attribute: "identity_start",
			message: `invalid integer value " " for "identity_start" on //ptah:schema:field at User.B`,
		},
		{
			name: "a blank identity increment", annotation: `//ptah:schema:field name="b" type="INTEGER" identity_start="5" identity_increment="  "`,
			directive: "ptah:schema:field", attribute: "identity_increment",
			message: `invalid integer value "  " for "identity_increment" on //ptah:schema:field at User.B`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, err := goschema.ParseSource(builtintest.Annotations(), "models.go", "package models\n\ntype User struct {\n\t"+test.annotation+"\n\tB int\n}\n")

			var refusal *ptaherr.ParseError
			c.Assert(err, qt.ErrorAs, &refusal)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidAttributeValue)
			c.Assert(refusal.File, qt.Equals, "models.go")
			c.Assert(refusal.Line, qt.Equals, 4)
			c.Assert(refusal.Directive, qt.Equals, test.directive)
			c.Assert(refusal.Attribute, qt.Equals, test.attribute)
			c.Assert(refusal.Error(), qt.Equals, test.message)
		})
	}
}

// TestParseSource_ABlankSequenceOption_FailurePath holds the integer options of
// a sequence written as white space alone, which would read as left out.
func TestParseSource_ABlankSequenceOption_FailurePath(t *testing.T) {
	for _, option := range []string{"start", "increment", "minvalue", "maxvalue", "cache"} {
		t.Run(option, func(t *testing.T) {
			c := qt.New(t)

			_, err := goschema.ParseSource(builtintest.Annotations(), "models.go",
				"package models\n\n//ptah:schema:sequence name=\"s\" "+option+"=\" \"\ntype _ struct{}\n")

			var refusal *ptaherr.ParseError
			c.Assert(err, qt.ErrorAs, &refusal)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidAttributeValue)
			c.Assert(refusal.Line, qt.Equals, 3)
			c.Assert(refusal.Attribute, qt.Equals, option)
			c.Assert(refusal.Error(), qt.Equals, `invalid integer value " " for "`+option+`" on //ptah:schema:sequence at s`)
		})
	}
}

// TestParseSource_AnEmptySequenceOption_HappyPath reads an empty option as one
// the directive leaves out.
func TestParseSource_AnEmptySequenceOption_HappyPath(t *testing.T) {
	c := qt.New(t)

	db, err := goschema.ParseSource(builtintest.Annotations(), "models.go",
		"package models\n\n//ptah:schema:sequence name=\"s\" start=\"\" increment=\"\" minvalue=\"\" maxvalue=\"\" cache=\"\"\ntype _ struct{}\n")

	c.Assert(err, qt.IsNil)
	c.Assert(db.Sequences, qt.HasLen, 1)
	sequence := db.Sequences[0]
	c.Assert([]*int64{sequence.Start, sequence.Increment, sequence.MinValue, sequence.MaxValue, sequence.Cache}, qt.DeepEquals, make([]*int64, 5))
}

// TestParseSource_IdentityOptions_HappyPath reads the integers a server takes,
// a sign and spaces around them included, and leaves free text to
// identity_options.
func TestParseSource_IdentityOptions_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		options   string
		start     string
		increment string
		free      string
		identity  string
	}{
		{name: "a start and a negative increment", options: `identity_start="5" identity_increment="-2"`, start: "5", increment: "-2", identity: "BY_DEFAULT"},
		{name: "an integer with a sign and spaces", options: `identity_start=" +7 " identity_generation="ALWAYS"`, start: "7", identity: "ALWAYS"},
		{name: "empty options", options: `identity_start="" identity_increment=""`},
		{name: "free text", options: `identity_options="MAXVALUE 100 CYCLE"`, free: "MAXVALUE 100 CYCLE", identity: "BY_DEFAULT"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			db, err := goschema.ParseSource(builtintest.Annotations(), "models.go",
				"package models\n\n//ptah:schema:table name=\"users\"\ntype User struct {\n\t//ptah:schema:field name=\"b\" type=\"INTEGER\" "+test.options+"\n\tB int\n}\n")

			c.Assert(err, qt.IsNil)
			c.Assert(db.Fields, qt.HasLen, 1)
			field := db.Fields[0]
			c.Assert([]string{field.IdentityStart, field.IdentityIncrement, field.IdentityOptions, field.IdentityGeneration}, qt.DeepEquals,
				[]string{test.start, test.increment, test.free, test.identity})
		})
	}
}
