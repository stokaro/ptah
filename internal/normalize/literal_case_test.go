package normalize_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/normalize"
)

// TestType_KeepsTheCaseOfALiteral lowers a type's words and keeps the case of
// each string literal in it. The server keeps a value of a MySQL ENUM or SET
// list as written, so enum('OK','x') is another type than enum('ok','x'):
// folded to one spelling, a change of case read as no change and was never
// planned. A doubled quote and a backslash escape do not end a literal, and a
// literal nothing closes keeps its case to the end.
func TestType_KeepsTheCaseOfALiteral(t *testing.T) {
	tests := []struct {
		name, input, want string
	}{
		{name: "an enum", input: "ENUM('OK','x')", want: "enum('OK','x')"},
		{name: "a set", input: "SET('A', 'b') CHARACTER SET UTF8MB4", want: "set('A', 'b') character set utf8mb4"},
		{name: "a doubled quote", input: "ENUM('It''S','Up')", want: "enum('It''S','Up')"},
		{name: "a backslash escape", input: `ENUM('A\'B','C')`, want: `enum('A\'B','C')`},
		{name: "a literal nothing closes", input: "ENUM('A", want: "enum('A"},
		{name: "no literal", input: "VARCHAR(10)", want: "varchar"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(normalize.Type(test.input), qt.Equals, test.want)
		})
	}
}
