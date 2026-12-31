package sqlident_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sqlident"
)

// TestDeclaredName_HappyPath reaches a declared name by the same spelling, or
// by the only one that differs in letter case.
func TestDeclaredName_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		declared []string
		written  string
		want     string
	}{
		{name: "the same name", declared: []string{"id", "note"}, written: "note", want: "note"},
		{name: "another case", declared: []string{"id", "note"}, written: "ID", want: "id"},
		{name: "the same name beside another case", declared: []string{"Id", "ID", "id"}, written: "id", want: "id"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, found := sqlident.DeclaredName(test.declared, test.written)

			c.Assert(found, qt.IsTrue)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestDeclaredName_FailurePath holds names that reach nothing, among them one
// that reaches two declared names.
func TestDeclaredName_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		declared []string
		written  string
	}{
		{name: "nothing declared", written: "id"},
		{name: "another name", declared: []string{"id"}, written: "idx"},
		{name: "a space at the end", declared: []string{"id"}, written: "id "},
		{name: "two names in another case", declared: []string{"Id", "ID"}, written: "id"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, found := sqlident.DeclaredName(test.declared, test.written)

			c.Assert(found, qt.IsFalse)
			c.Assert(got, qt.Equals, "")
		})
	}
}
