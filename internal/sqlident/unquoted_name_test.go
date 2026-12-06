package sqlident_test

import (
	"bufio"
	"fmt"
	"os"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sqlident"
)

// TestUnquotedName names the object a statement creates with a name written
// without quotes. On Oracle a name Ident writes bare stays as written, and any
// other name is the name the server stores, every letter in upper case, so
// Ident writes it quoted and names the same object. A dialect whose
// descriptor states no fold keeps every name.
func TestUnquotedName(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		written string
		want    string
	}{
		{name: "oracle plain lower case", dialect: "oracle", written: "orders", want: "orders"},
		{name: "oracle plain with a number sign", dialect: "oracle", written: "a#b", want: "a#b"},
		{name: "oracle accented letters", dialect: "oracle", written: "été", want: "ÉTÉ"},
		{name: "oracle dotless i, which folds to ASCII", dialect: "oracle", written: "ıdx", want: "IDX"},
		{name: "oracle dotted capital I", dialect: "oracle", written: "İdx", want: "İDX"},
		{name: "oracle final sigma", dialect: "oracle", written: "σς", want: "ΣΣ"},
		{name: "oracle Georgian, folded to Mtavruli", dialect: "oracle", written: "ა", want: "Ა"},
		{name: "oracle sharp s, which has no one-rune upper case", dialect: "oracle", written: "straße", want: "STRAßE"},
		{name: "oracle keyword", dialect: "oracle", written: "comment", want: "COMMENT"},
		{name: "oracle name in upper case already", dialect: "oracle", written: "ÉTÉ", want: "ÉTÉ"},
		{name: "postgres states no fold", dialect: "postgres", written: "été", want: "été"},
		{name: "a dialect nothing describes", dialect: "duckdb", written: "été", want: "été"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(sqlident.UnquotedName(test.dialect, test.written), qt.Equals, test.want)
		})
	}
}

// TestUnquotedName_FoldsAsOracleStores reads the measurement in
// testdata/oracle_unquoted_fold.txt: each cased code point Oracle took in an
// unquoted name, and the code point it stored. The name a before the code
// point is the alias the measurement wrote. A Unicode version that maps a
// letter another way than Oracle 23.26 does reddens this test, and the
// measurement has to be taken again.
func TestUnquotedName_FoldsAsOracleStores(t *testing.T) {
	c := qt.New(t)
	measured := foldMeasurement(c)
	folded := make(map[string]string, len(measured))
	for written := range measured {
		folded[written] = sqlident.UnquotedName("oracle", written)
	}

	c.Assert(len(measured), qt.Equals, 2882)
	c.Assert(folded, qt.DeepEquals, measured)
}

// foldMeasurement reads testdata/oracle_unquoted_fold.txt into the names the
// measurement wrote, a before each code point, and the names Oracle stored.
func foldMeasurement(c *qt.C) map[string]string {
	c.Helper()
	file, err := os.Open("testdata/oracle_unquoted_fold.txt")
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(file.Close(), qt.IsNil) }()
	measured := make(map[string]string)
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		written, stored, found := strings.Cut(scanner.Text(), " ")
		if !found || strings.HasPrefix(written, "#") {
			continue
		}
		measured["a"+codePoint(c, written)] = "A" + codePoint(c, stored)
	}
	c.Assert(scanner.Err(), qt.IsNil)
	return measured
}

// codePoint is the character a hex code point of the measurement names.
func codePoint(c *qt.C, hex string) string {
	c.Helper()
	var value rune
	read, err := fmt.Sscanf(hex, "%x", &value)
	c.Assert(err, qt.IsNil)
	c.Assert(read, qt.Equals, 1)
	return string(value)
}
