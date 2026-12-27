package pgtypename_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/pgtypename"
)

// TestSpell_QuotesWhatTheServerReadsAsAnotherName holds each part to the
// spelling PostgreSQL reads back as the same name.
func TestSpell_QuotesWhatTheServerReadsAsAnotherName(t *testing.T) {
	tests := []struct {
		label, schema, name, want string
	}{
		{label: "a plain name", name: "mood", want: "mood"},
		{label: "a plain name in a schema", schema: "app", name: "mood_2", want: "app.mood_2"},
		{label: "a letter case", schema: "public", name: "Role", want: `public."Role"`},
		{label: "a schema's letter case", schema: "App", name: "mood", want: `"App".mood`},
		{label: "a space", name: "My Enum", want: `"My Enum"`},
		{label: "a hyphen", schema: "My-Schema", name: "e", want: `"My-Schema".e`},
		{label: "a dot in a name", schema: "app", name: "a.b", want: `app."a.b"`},
		{label: "a quote in a name", name: `a"b`, want: `"a""b"`},
		{label: "a reserved word", name: "order", want: `"order"`},
		{label: "a word the grammar reads as a built-in type", name: "float", want: `"float"`},
		{label: "a leading digit", name: "2fa", want: `"2fa"`},
		{label: "a statement in a name", name: "x); DROP TABLE canary; --", want: `"x); DROP TABLE canary; --"`},
		{label: "a letter outside ASCII", name: "größe", want: `"größe"`},
	}
	for _, test := range tests {
		t.Run(test.label, func(t *testing.T) {
			c := qt.New(t)

			spelled := pgtypename.Spell(test.schema, test.name)
			read, ok := pgtypename.Parse(spelled)

			c.Assert(spelled, qt.Equals, test.want)
			c.Assert(ok, qt.IsTrue)
			c.Assert([]string{read.Schema, read.Name}, qt.DeepEquals, []string{test.schema, test.name})
		})
	}
}

// TestParse_ReadsANameAsTheServerDoes pins which name each spelling names and
// what is not part of it.
func TestParse_ReadsANameAsTheServerDoes(t *testing.T) {
	tests := []struct {
		spelling string
		want     pgtypename.Ref
	}{
		{spelling: "Mood", want: pgtypename.Ref{Name: "mood"}},
		{spelling: `"Mood"`, want: pgtypename.Ref{Name: "Mood", Quoted: true}},
		{spelling: `App."Mood"`, want: pgtypename.Ref{Schema: "app", Name: "Mood", Quoted: true}},
		{spelling: `"App".MOOD`, want: pgtypename.Ref{Schema: "App", Name: "mood"}},
		{spelling: `"a.b"."c""d"`, want: pgtypename.Ref{Schema: "a.b", Name: `c"d`, Quoted: true}},
		{spelling: "mood[]", want: pgtypename.Ref{Name: "mood", Array: true}},
		{spelling: "mood[3][]", want: pgtypename.Ref{Name: "mood", Array: true}},
		{spelling: "mood ARRAY[4]", want: pgtypename.Ref{Name: "mood", Array: true}},
		{spelling: "extensions.vector( 384 )[]", want: pgtypename.Ref{Schema: "extensions", Name: "vector", Modifier: "(384)", Array: true}},
		{spelling: " numeric(10, 2) ", want: pgtypename.Ref{Name: "numeric", Modifier: "(10,2)"}},
	}
	for _, test := range tests {
		t.Run(test.spelling, func(t *testing.T) {
			c := qt.New(t)

			ref, ok := pgtypename.Parse(test.spelling)

			c.Assert(ok, qt.IsTrue)
			c.Assert(ref, qt.Equals, test.want)
		})
	}
}

// TestParse_AnswersFalseForOtherText leaves a built-in type of several words,
// a name of three parts and broken text to the caller.
func TestParse_AnswersFalseForOtherText(t *testing.T) {
	for _, spelling := range []string{
		"", "character varying(10)", "timestamp(3) with time zone", "double precision", "a.b.c", "a.", ".b", `"`, `""`,
		"vector(384", "mood[", "mood[a]", "mood; DROP TABLE t", "'mood'",
	} {
		t.Run(spelling, func(t *testing.T) {
			c := qt.New(t)

			ref, ok := pgtypename.Parse(spelling)

			c.Assert(ok, qt.IsFalse)
			c.Assert(ref, qt.Equals, pgtypename.Ref{})
		})
	}
}

// TestRef_String writes what Parse read in the spelling the server takes.
func TestRef_String(t *testing.T) {
	tests := []struct {
		spelling, want, wantQuoted string
	}{
		{spelling: "MOOD", want: "mood", wantQuoted: `"mood"`},
		{spelling: `"public"."mood"[][]`, want: "public.mood[]", wantQuoted: `"public"."mood"[]`},
		{spelling: `"App"."Vec"( 3 )`, want: `"App"."Vec"(3)`, wantQuoted: `"App"."Vec"(3)`},
		{spelling: `"x (y)"`, want: `"x (y)"`, wantQuoted: `"x (y)"`},
	}
	for _, test := range tests {
		t.Run(test.spelling, func(t *testing.T) {
			c := qt.New(t)

			ref, ok := pgtypename.Parse(test.spelling)

			c.Assert(ok, qt.IsTrue)
			c.Assert(ref.String(), qt.Equals, test.want)
			c.Assert(ref.QuotedString(), qt.Equals, test.wantQuoted)
		})
	}
}

// TestDeclaredFromSQL pins which text of a column's type changes on its way
// into a model that does not say SQL wrote it: the text a declaration has as its
// name to the letter, which SQL reads in lower case.
func TestDeclaredFromSQL(t *testing.T) {
	declared := pgtypename.Declared{{Name: "Mood"}, {Schema: "App", Name: "Vec"}, {Name: "plain"}}
	tests := []struct {
		text, want string
	}{
		{text: "Mood", want: "mood"},
		{text: "Vec[3]", want: "vec[3]"},
		{text: `"Mood"`, want: `"Mood"`},
		{text: "MOOD", want: "MOOD"},
		{text: "PLAIN", want: "PLAIN"},
		{text: "STRING(20)", want: "STRING(20)"},
		{text: "GEOMETRY(Point,4326)", want: "GEOMETRY(Point,4326)"},
		{text: "VARCHAR(20)", want: "VARCHAR(20)"},
		{text: "TIMESTAMP WITH TIME ZONE", want: "TIMESTAMP WITH TIME ZONE"},
	}
	for _, test := range tests {
		t.Run(test.text, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(declared.FromSQL(test.text), qt.Equals, test.want)
		})
	}
}
