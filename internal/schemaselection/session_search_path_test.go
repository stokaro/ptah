package schemaselection_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/schemaselection"
)

// TestSessionSearchPath_HappyPath pins the search_path a URL makes the session
// start with. The rows come from PostgreSQL 18.6 and CockroachDB 26.4.1
// through pgx 5.13.0, each one connected and asked current_schemas(false):
// both places a URL sets it, the precedence between them, the server's
// grammar for `options`, and the folding of a name written without quotes.
func TestSessionSearchPath_HappyPath(t *testing.T) {
	tests := []struct {
		name        string
		rawURL      string
		wantRaw     string
		wantSchemas []string
	}{
		{
			name:        "the search_path parameter",
			rawURL:      "postgres://h/db?search_path=other",
			wantRaw:     "other",
			wantSchemas: []string{"other"},
		},
		{
			name:        "a parameter name in another case",
			rawURL:      "postgres://h/db?Search_Path=other",
			wantRaw:     "other",
			wantSchemas: []string{"other"},
		},
		{
			name:        "options with an attached -c",
			rawURL:      "postgres://h/db?options=-csearch_path%3Dother",
			wantRaw:     "other",
			wantSchemas: []string{"other"},
		},
		{
			name:        "options with a separate -c",
			rawURL:      "postgres://h/db?options=-c%20search_path%3Dother",
			wantRaw:     "other",
			wantSchemas: []string{"other"},
		},
		{
			name:        "options with a long switch",
			rawURL:      "postgres://h/db?options=--search_path%3Dother",
			wantRaw:     "other",
			wantSchemas: []string{"other"},
		},
		{
			name:        "a setting name with a dash and in upper case",
			rawURL:      "postgres://h/db?options=-c%20SEARCH-PATH%3Dother",
			wantRaw:     "other",
			wantSchemas: []string{"other"},
		},
		{
			name:        "a -c inside a switch cluster",
			rawURL:      "postgres://h/db?options=-ec%20search_path%3Dother",
			wantRaw:     "other",
			wantSchemas: []string{"other"},
		},
		{
			name:        "a switch value that looks like -c",
			rawURL:      "postgres://h/db?options=-d%20-c%20-c%20search_path%3Dother",
			wantRaw:     "other",
			wantSchemas: []string{"other"},
		},
		{
			name:        "white space around the arguments",
			rawURL:      "postgres://h/db?options=%20%20-c%09search_path%3Dother%20",
			wantRaw:     "other",
			wantSchemas: []string{"other"},
		},
		{
			name:        "the parameter wins over a later option",
			rawURL:      "postgres://h/db?search_path=public&options=-csearch_path%3Dother",
			wantRaw:     "public",
			wantSchemas: []string{"public"},
		},
		{
			name:        "the parameter wins over an earlier option",
			rawURL:      "postgres://h/db?options=-csearch_path%3Dother&search_path=public",
			wantRaw:     "public",
			wantSchemas: []string{"public"},
		},
		{
			name:        "a later option wins in one options value",
			rawURL:      "postgres://h/db?options=-csearch_path%3Dpublic%20-csearch_path%3Dother",
			wantRaw:     "other",
			wantSchemas: []string{"other"},
		},
		{
			name:        "a later options parameter wins",
			rawURL:      "postgres://h/db?options=-csearch_path%3Dother&options=-csearch_path%3Dpublic",
			wantRaw:     "public",
			wantSchemas: []string{"public"},
		},
		{
			name:        "a later search_path parameter wins",
			rawURL:      "postgres://h/db?search_path=other&search_path=public",
			wantRaw:     "public",
			wantSchemas: []string{"public"},
		},
		{
			name:        "a backslash keeps a space inside an argument",
			rawURL:      "postgres://h/db?options=-csearch_path%3D%22a%5C%20b%22",
			wantRaw:     `"a b"`,
			wantSchemas: []string{"a b"},
		},
		{
			name:        "a backslash before a comma",
			rawURL:      "postgres://h/db?options=-csearch_path%3Dother%5C,public",
			wantRaw:     "other,public",
			wantSchemas: []string{"other", "public"},
		},
		{
			name:        "a doubled backslash is one",
			rawURL:      "postgres://h/db?options=-c%20search_path%3Dother%5C%5C",
			wantRaw:     `other\`,
			wantSchemas: []string{`other\`},
		},
		{
			name:        "an unquoted name folds to lower case",
			rawURL:      "postgres://h/db?search_path=Other",
			wantRaw:     "Other",
			wantSchemas: []string{"other"},
		},
		{
			name:        "a quoted name keeps its case",
			rawURL:      "postgres://h/db?search_path=%22Other%22",
			wantRaw:     `"Other"`,
			wantSchemas: []string{"Other"},
		},
		{
			name:        "an unquoted name in options folds to lower case",
			rawURL:      "postgres://h/db?options=-csearch_path%3DOther",
			wantRaw:     "Other",
			wantSchemas: []string{"other"},
		},
		{
			name:        "a plus sign is kept as written",
			rawURL:      "postgres://h/db?search_path=a+b",
			wantRaw:     "a+b",
			wantSchemas: []string{"a+b"},
		},
		{
			name:        "white space around each entry",
			rawURL:      "postgres://h/db?search_path=other%20,%20public",
			wantRaw:     "other , public",
			wantSchemas: []string{"other", "public"},
		},
		{
			name:        "CockroachDB is in the PostgreSQL family",
			rawURL:      "cockroachdb://h/db?options=-csearch_path%3Dother",
			wantRaw:     "other",
			wantSchemas: []string{"other"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)

			got, err := schemaselection.SessionSearchPath(test.rawURL)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, schemaselection.SearchPath{Raw: test.wantRaw, Schemas: test.wantSchemas})
		})
	}
}

// TestSessionSearchPath_SetsNone pins the URLs that set no search_path: no URL,
// another dialect, an empty value, an options value that sets another
// parameter or hands the setting to a switch that takes a value, and the two
// spellings the server refuses at connection, a -c naming no value and an
// `Options` key, which it reads as a parameter name.
func TestSessionSearchPath_SetsNone(t *testing.T) {
	tests := []struct {
		name   string
		rawURL string
	}{
		{name: "no URL", rawURL: ""},
		{name: "no search_path", rawURL: "postgres://h/db?sslmode=disable"},
		{name: "an empty search_path", rawURL: "postgres://h/db?search_path="},
		{name: "a search_path of white space", rawURL: "postgres://h/db?search_path=%20"},
		{name: "options sets another parameter", rawURL: "postgres://h/db?options=-c%20statement_timeout%3D5s"},
		{name: "options names search_path without a value", rawURL: "postgres://h/db?options=-c%20search_path"},
		{name: "a switch takes search_path as its value", rawURL: "postgres://h/db?options=-d%20-csearch_path%3Dother"},
		{name: "an options key in another case", rawURL: "postgres://h/db?Options=-csearch_path%3Dother"},
		{name: "MySQL", rawURL: "mysql://root@h:3306/db?search_path=other"},
		{name: "SQLite", rawURL: "sqlite://file?mode=memory&search_path=other"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)

			got, err := schemaselection.SessionSearchPath(test.rawURL)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, schemaselection.SearchPath{})
		})
	}
}

// TestSessionSearchPath_FailurePath pins the values the server refuses as a
// list, measured on PostgreSQL 18.6 as `invalid value for parameter
// "search_path"`: no schema can be read from them.
func TestSessionSearchPath_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		rawURL  string
		wantErr string
	}{
		{
			name:    "an unterminated quote",
			rawURL:  "postgres://h/db?search_path=%22other",
			wantErr: `the database URL sets search_path "\\"other", which is not a list of schema names the server accepts`,
		},
		{
			name:    "an unquoted name with a space in options",
			rawURL:  "postgres://h/db?options=-csearch_path%3Da%5C%20b",
			wantErr: `the database URL sets search_path "a b", which is not a list of schema names the server accepts`,
		},
		{
			name:    "an empty entry",
			rawURL:  "postgres://h/db?search_path=other,,public",
			wantErr: `the database URL sets search_path "other,,public", which is not a list of schema names the server accepts`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)

			got, err := schemaselection.SessionSearchPath(test.rawURL)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(got, qt.DeepEquals, schemaselection.SearchPath{})
		})
	}
}
