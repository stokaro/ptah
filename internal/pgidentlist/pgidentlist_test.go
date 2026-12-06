package pgidentlist_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/pgidentlist"
)

// TestSplit_HappyPath pins the lists the server accepts: a part without
// quotes folds its ASCII letters, a quoted part keeps its case and reads a
// doubled quote as one, white space around a part is skipped, and empty text
// is an empty list.
func TestSplit_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		text      string
		separator byte
		want      []string
	}{
		{name: "one name", text: "users", separator: '.', want: []string{"users"}},
		{name: "a qualified name", text: "app.Users", separator: '.', want: []string{"app", "users"}},
		{name: "a quoted part", text: `"App"."Users"`, separator: '.', want: []string{"App", "Users"}},
		{name: "a doubled quote", text: `"a""b"`, separator: '.', want: []string{`a"b`}},
		{name: "a comma list", text: "other,public", separator: ',', want: []string{"other", "public"}},
		{name: "white space around parts", text: " Other ,\t\"Public\" ", separator: ',', want: []string{"other", "Public"}},
		{name: "a dot inside a comma list", text: "a.b,c", separator: ',', want: []string{"a.b", "c"}},
		{name: "a non-ASCII letter keeps its case", text: "Ärger", separator: ',', want: []string{"Ärger"}},
		{name: "empty text", text: "", separator: ',', want: nil},
		{name: "white space only", text: " \t", separator: ',', want: nil},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)

			got, ok := pgidentlist.Split(test.text, test.separator)

			c.Assert(ok, qt.IsTrue)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestSplit_FailurePath pins the lists the server refuses: an empty part, a
// trailing separator, an unterminated or empty quote, and text between two
// parts that is not the separator.
func TestSplit_FailurePath(t *testing.T) {
	tests := []struct {
		name      string
		text      string
		separator byte
	}{
		{name: "an empty part", text: "a,,b", separator: ','},
		{name: "a leading separator", text: ",a", separator: ','},
		{name: "a trailing separator", text: "a,", separator: ','},
		{name: "an unterminated quote", text: `"a`, separator: ','},
		{name: "an empty quoted part", text: `""`, separator: ','},
		{name: "a space inside an unquoted part", text: "a b", separator: ','},
		{name: "text after a quoted part", text: `"a"b`, separator: '.'},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)

			got, ok := pgidentlist.Split(test.text, test.separator)

			c.Assert(ok, qt.IsFalse)
			c.Assert(got, qt.IsNil)
		})
	}
}

// TestFoldUnquoted pins that only ASCII letters fold.
func TestFoldUnquoted(t *testing.T) {
	c := qt.New(t)
	c.Assert(pgidentlist.FoldUnquoted("OtherÄ_1"), qt.Equals, "otherÄ_1")
}
