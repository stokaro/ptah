package sqlident_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sqlident"
)

// TestSameName pairs a name of a statement with the one the catalog stores for
// it. The Oracle rows are what 23.26.4 stored.
func TestSameName(t *testing.T) {
	tests := []struct {
		name, dialect, written, stored string
		want                           bool
	}{
		{name: "a bare name", dialect: "oracle", written: "x#y", stored: "X#Y", want: true},
		{name: "letters outside ASCII", dialect: "oracle", written: "höhe", stored: "HÖHE", want: true},
		{name: "Cyrillic letters", dialect: "oracle", written: "имя", stored: "ИМЯ", want: true},
		{name: "a letter without an upper case", dialect: "oracle", written: "straße", stored: "STRAßE", want: true},
		{name: "a letter whose upper case is ASCII", dialect: "oracle", written: "ı", stored: "I", want: true},
		{name: "a name in quotes", dialect: "oracle", written: `"höhe"`, stored: "höhe", want: true},
		{name: "a name in quotes in another case", dialect: "oracle", written: `"höhe"`, stored: "HÖHE"},
		{name: "another name", dialect: "oracle", written: "hohe", stored: "HÖHE"},
		{name: "a dialect whose names Ptah does not fold", dialect: "postgres", written: "Total", stored: "total"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlident.SameName(test.dialect, test.written, test.stored), qt.Equals, test.want)
		})
	}
}
