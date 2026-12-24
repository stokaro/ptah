package chviewstorage_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/chviewstorage"
)

// TestReplacePrefix holds the prefix to what ClickHouse computes. Each hash is
// what 24.10.4.191 and 26.12.5.12 answer for `SELECT
// lower(hex(sipHash64('...')))` over the database and the table together. The
// lengths cover data shorter than a block of eight bytes, a whole number of
// blocks, and a rest after them. A hash that begins with zeros keeps them.
func TestReplacePrefix(t *testing.T) {
	tests := []struct {
		name, database, table, want string
	}{
		{name: "nothing", want: "_tmp_replace_1e924b9d737700d7_"},
		{name: "one byte", database: "x", want: "_tmp_replace_60e593e15a57e705_"},
		{name: "seven bytes", database: "xxx", table: "xxxx", want: "_tmp_replace_e96a5cecc552805f_"},
		{name: "one block", database: "xxx", table: "xxxxx", want: "_tmp_replace_401140782fc56c2f_"},
		{name: "a block and a byte", database: "xxx", table: "xxxxxx", want: "_tmp_replace_67abfe316c4175e0_"},
		{name: "fifteen bytes", database: "x", table: strings.Repeat("x", 14), want: "_tmp_replace_d28b087d4a3ec414_"},
		{name: "two blocks", database: "x", table: strings.Repeat("x", 15), want: "_tmp_replace_7e57c208cf68b89b_"},
		{name: "sixty-three bytes", database: "x", table: strings.Repeat("x", 62), want: "_tmp_replace_13f7a16a1e34d537_"},
		{
			name: "the table a refresh writes, with a leading zero", database: "analytics",
			table: ".tmp.inner_id.7f3c6c1e-6a4e-4a55-9d0b-0c6a4d1b2f10", want: "_tmp_replace_076aa9005c2be772_",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(chviewstorage.ReplacePrefix(test.database, test.table), qt.Equals, test.want)
		})
	}
}
