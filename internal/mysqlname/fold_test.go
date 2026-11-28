package mysqlname_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/mysqlname"
)

// A server that folds names stores each name lower-cased by its own case
// table, measured over the whole Basic Multilingual Plane. The rows pin the
// characters where Go's table and the server's part, beside some they share.
func TestLowered(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{name: "ASCII", in: "Sales_T1", want: "sales_t1"},
		{name: "Latin-1", in: "ÀÉÞ", want: "àéþ"},
		{name: "the dotted capital I", in: "İ", want: "i"},
		{name: "the Kelvin sign", in: "K", want: "k"},
		{name: "the Angstrom sign", in: "Å", want: "å"},
		{name: "the Ohm sign", in: "Ω", want: "ω"},
		{name: "Greek", in: "ΣΑΛΑ", want: "σαλα"},
		{name: "Cyrillic", in: "ТАБ", want: "таб"},
		{name: "fullwidth Latin", in: "Ｔ", want: "ｔ"},
		{name: "the capital sharp s stays", in: "ẞ", want: "ẞ"},
		{name: "the capital theta symbol stays", in: "ϴ", want: "ϴ"},
		{name: "the capital beta of Latin Extended-D stays", in: "Ꞵ", want: "Ꞵ"},
		{name: "the long s stays", in: "ſ", want: "ſ"},
		{name: "a character outside the plane stays", in: "\U00010400", want: "\U00010400"},
		{name: "glob characters stay", in: "T*?[A-Z]", want: "t*?[a-z]"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(mysqlname.Lowered(test.in), qt.Equals, test.want)
		})
	}
}
