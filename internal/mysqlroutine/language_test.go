package mysqlroutine_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/mysqlroutine"
)

// TestRunsLanguage_AcceptsSQLAndTheListedLanguages pins the predicate the
// MySQL-family renderer and planner share: SQL and no language run on every
// target, and another language runs only where the target lists it. MySQL
// lists javascript, so a JavaScript routine is rendered there; MariaDB lists
// none, so it is skipped there.
func TestRunsLanguage_AcceptsSQLAndTheListedLanguages(t *testing.T) {
	javascript := []string{"javascript"}
	for _, test := range []struct {
		name     string
		language string
		external []string
		want     bool
	}{
		{name: "no language", language: "", want: true},
		{name: "SQL in another case", language: " SQL ", want: true},
		{name: "a listed language", language: "JavaScript", external: javascript, want: true},
		{name: "a language the target does not list", language: "javascript", want: false},
		{name: "another language", language: "plpgsql", external: javascript, want: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(mysqlroutine.RunsLanguage(test.language, test.external), qt.Equals, test.want)
		})
	}
}

// TestExternal_ReportsALanguageOtherThanSQL pins which routines have a body
// the server keeps as a string rather than a statement.
func TestExternal_ReportsALanguageOtherThanSQL(t *testing.T) {
	for _, test := range []struct {
		language string
		want     bool
	}{
		{language: "", want: false},
		{language: "sql", want: false},
		{language: "SQL", want: false},
		{language: "javascript", want: true},
	} {
		t.Run(test.language, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(mysqlroutine.External(test.language), qt.Equals, test.want)
		})
	}
}

// TestLanguageFromCatalog_HappyPath reads the EXTERNAL_LANGUAGE a routine's
// row reports. Read as SQL whatever the catalog said, a JavaScript routine
// was written again as an SQL routine whose body is JavaScript.
func TestLanguageFromCatalog_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name, reported, want string
	}{
		{name: "MySQL's SQL", reported: "SQL", want: "sql"},
		{name: "MariaDB's NULL", reported: "", want: "sql"},
		{name: "JavaScript", reported: "JAVASCRIPT", want: "javascript"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := mysqlroutine.LanguageFromCatalog(test.reported, []string{"javascript"})

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestLanguageFromCatalog_FailurePath refuses by name a language the target
// does not list, rather than reading the routine as SQL.
func TestLanguageFromCatalog_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name     string
		reported string
		external []string
		wantErr  string
	}{
		{
			name: "a language no target lists", reported: "WASM", external: []string{"javascript"},
			wantErr: "it is written in language WASM, which Ptah does not model on this target",
		},
		{
			name: "JavaScript on a target that lists none", reported: "JAVASCRIPT",
			wantErr: "it is written in language JAVASCRIPT, which Ptah does not model on this target",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := mysqlroutine.LanguageFromCatalog(test.reported, test.external)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(got, qt.Equals, "")
		})
	}
}

// TestLanguageFromCharacteristics_HappyPath reads the language a routine's
// characteristics name, as the SQL reader collects them: the last LANGUAGE
// clause, with a comment inside it, and SQL where none names one.
func TestLanguageFromCharacteristics_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name            string
		characteristics []string
		want            string
	}{
		{name: "none", characteristics: []string{"DETERMINISTIC"}, want: "sql"},
		{name: "SQL", characteristics: []string{"LANGUAGE SQL", "NO SQL"}, want: "sql"},
		{name: "JavaScript", characteristics: []string{"DETERMINISTIC", "LANGUAGE JAVASCRIPT"}, want: "javascript"},
		{name: "a comment inside the clause", characteristics: []string{"LANGUAGE /* js */ javascript"}, want: "javascript"},
		{name: "the last clause", characteristics: []string{"LANGUAGE JAVASCRIPT", "LANGUAGE SQL"}, want: "sql"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := mysqlroutine.LanguageFromCharacteristics(test.characteristics, []string{"javascript"})

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestLanguageFromCharacteristics_FailurePath refuses by name a language the
// target does not list, as MariaDB lists none.
func TestLanguageFromCharacteristics_FailurePath(t *testing.T) {
	c := qt.New(t)

	got, err := mysqlroutine.LanguageFromCharacteristics([]string{"LANGUAGE JAVASCRIPT"}, nil)

	c.Assert(err, qt.ErrorMatches, "it is written in language JAVASCRIPT, which Ptah does not model on this target")
	c.Assert(got, qt.Equals, "")
}

// TestQuotedBody_HappyPath takes the source of a routine in another language
// out of the dollar quotes SHOW CREATE prints around it, as MySQL 26.10.0
// prints them, and keeps every byte between them.
func TestQuotedBody_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name, stored, want string
	}{
		{name: "a function", stored: "AS $$return x + 1$$", want: "return x + 1"},
		{name: "spaces kept inside", stored: "AS $$ let y = x; $$", want: " let y = x; "},
		{name: "a tag", stored: "AS $JAVASCRIPT$return '$$' + \"it's\"$JAVASCRIPT$", want: "return '$$' + \"it's\""},
		{name: "a line break before the body", stored: "as\n$$return 1$$\n", want: "return 1"},
		{name: "an empty source", stored: "AS $$$$", want: ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := mysqlroutine.QuotedBody(test.stored)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestQuotedBody_FailurePath refuses a body of another shape rather than
// guessing where the source starts or ends.
func TestQuotedBody_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name, stored, wantErr string
	}{
		{name: "an SQL body", stored: "RETURN x + 1", wantErr: `the body "RETURN x \+ 1" does not start with AS and a dollar quote`},
		{name: "AS joined to the quote", stored: "AS$$x$$", wantErr: `the body "AS\$\$x\$\$" does not start with AS and a dollar quote`},
		{name: "a string literal", stored: "AS 'return 1'", wantErr: `the body "AS 'return 1'" does not start with AS and a dollar quote`},
		{name: "no closing quote", stored: "AS $$return 1", wantErr: `the body "AS \$\$return 1" does not end with \$\$`},
		{name: "another closing tag", stored: "AS $a$return 1$b$", wantErr: `the body "AS \$a\$return 1\$b\$" does not end with \$a\$`},
		{name: "a tag that is no tag", stored: "AS $a-b$x$a-b$", wantErr: `the body "AS \$a-b\$x\$a-b\$" opens no dollar quote`},
		{name: "a lone dollar sign", stored: "AS $", wantErr: `the body "AS \$" opens no dollar quote`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := mysqlroutine.QuotedBody(test.stored)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(got, qt.Equals, "")
		})
	}
}
