package sqlservername_test

import (
	"strings"
	"testing"
	"unicode/utf16"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sqlservername"
)

func TestPrimaryKey(t *testing.T) {
	tests := []struct {
		name  string
		table string
		want  string
	}{
		{name: "a short name", table: "orders", want: "orders_pkey"},
		{name: "the longest name the suffix fits", table: strings.Repeat("t", 123), want: strings.Repeat("t", 123) + "_pkey"},
		{name: "a name that would not fit", table: strings.Repeat("t", 125), want: strings.Repeat("t", 114) + "_7c217e06_pkey"},
		{
			// A rune outside the Basic Multilingual Plane is two UTF-16 code
			// units, so 62 of them leave no room for the suffix.
			name:  "a name counted in UTF-16 code units",
			table: strings.Repeat("\U0001F600", 62),
			want:  strings.Repeat("\U0001F600", 57) + "_7270b9b9_pkey",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := sqlservername.PrimaryKey(test.table)

			c.Assert(got, qt.Equals, test.want)
			c.Assert(len(utf16.Encode([]rune(got))) <= 128, qt.IsTrue)
		})
	}
}

// TestPrimaryKey_LongNamesThatStartAlike pins the hash: two long names that
// share the part a cut keeps take two names.
func TestPrimaryKey_LongNamesThatStartAlike(t *testing.T) {
	c := qt.New(t)
	stem := strings.Repeat("t", 130)

	c.Assert(sqlservername.PrimaryKey(stem+"a"), qt.Not(qt.Equals), sqlservername.PrimaryKey(stem+"b"))
}

// TestNumberedPrimaryKey numbers the derived name inside the length SQL Server
// takes. A table of 124 characters fills the limit with _pkey, and one of 128
// fills it with the hashed name, so the number appended to either gives 129
// characters, which the server refuses with Msg 103 (stokaro/ptah#7464). The
// stem is cut instead, and the hash keeps the name apart from the table's
// other numbers.
func TestNumberedPrimaryKey(t *testing.T) {
	long := strings.Repeat("t", 128)
	tests := []struct {
		name   string
		table  string
		number int
		want   string
	}{
		{name: "a short name", table: "nt", number: 1, want: "nt_pkey1"},
		{name: "the longest name the suffix and the number fit", table: strings.Repeat("t", 122), number: 1, want: strings.Repeat("t", 122) + "_pkey1"},
		{name: "a name the suffix fits and the number does not", table: strings.Repeat("t", 123), number: 1, want: strings.Repeat("t", 113) + "_fa8e9404_pkey1"},
		{name: "a hashed name", table: long, number: 1, want: long[:113] + "_" + sqlservername.PrimaryKey(long)[115:123] + "_pkey1"},
		{name: "a hashed name with two digits", table: long, number: 12, want: long[:112] + "_" + sqlservername.PrimaryKey(long)[115:123] + "_pkey12"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got := sqlservername.NumberedPrimaryKey(test.table, test.number)
			c.Assert(got, qt.Equals, test.want)
			c.Assert(len(utf16.Encode([]rune(got))) <= 128, qt.IsTrue)
		})
	}
}
