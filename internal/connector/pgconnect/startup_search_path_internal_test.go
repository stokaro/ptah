package pgconnect

// White-box testing required: the spelling is what pgx sends in the startup
// packet, and no exported result carries it. A direct server reads every
// spelling here as the same schemas, so only a pooling proxy tells them apart;
// TestPostgresPooledProxySelectsASchemaItCannotSetAsWrittenE2E drives that path
// under integration/.

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

func TestPoolerSearchPath(t *testing.T) {
	tests := []struct {
		name  string
		value string
		want  string
	}{
		{name: "a plain name is kept", value: "app", want: "app"},
		{name: "a name in upper case is kept, since SET folds it too", value: "App", want: "App"},
		{name: "a list of plain names is kept with its spacing", value: "app, public", want: "app, public"},
		{name: "a quoted name is kept", value: `"a+b"`, want: `"a+b"`},
		{name: "a name holding a plus sign is quoted", value: "a+b", want: `"a+b"`},
		{name: "the quoted name is the folded one", value: "A+B", want: `"a+b"`},
		{name: "a reserved word is quoted", value: "user", want: `"user"`},
		{name: "default is quoted, since SET reads it as a reset", value: "Default", want: `"default"`},
		{name: "a name beginning with a digit is quoted", value: "1app", want: `"1app"`},
		{name: "$user is quoted", value: "$user,public", want: `"$user",public`},
		{name: "a dollar sign inside a name is kept", value: "app$1", want: "app$1"},
		{name: "a double quote inside an unquoted name is doubled", value: `a"b`, want: `"a""b"`},
		{name: "a letter outside ASCII is kept", value: "Café", want: "Café"},
		{name: "one entry of a list is quoted, the others kept", value: `"x" , a-b,public`, want: `"x","a-b",public`},
		{name: "an empty value is kept", value: "", want: ""},
		{name: "white space alone is kept", value: "  ", want: "  "},
		{name: "an unterminated quote is left for the server", value: `"a+b`, want: `"a+b`},
		{name: "an empty entry is left for the server", value: "a+b,,c", want: "a+b,,c"},
		{name: "a trailing comma is left for the server", value: "a+b,", want: "a+b,"},
		{name: "two names without a comma are left for the server", value: "a+b c", want: "a+b c"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(poolerSearchPath(test.value), qt.Equals, test.want)
		})
	}
}

func TestConvertPostgresWireURL_SearchPath(t *testing.T) {
	tests := []struct {
		name string
		url  string
		want string
	}{
		{
			name: "a URL whose search_path SET reads as written is unchanged",
			url:  "postgres://u@h/db?sslmode=disable&search_path=app&options=-c%20x%3Dy",
			want: "postgres://u@h/db?sslmode=disable&search_path=app&options=-c%20x%3Dy",
		},
		{
			name: "a plus sign is quoted, the other parameters kept byte for byte",
			url:  "postgres://u@h/db?options=-c%20x%3Dy&search_path=a+b&sslmode=disable",
			want: "postgres://u@h/db?options=-c%20x%3Dy&search_path=%22a%2Bb%22&sslmode=disable",
		},
		{
			name: "an escaped plus sign is quoted",
			url:  "postgres://u@h/db?search_path=a%2Bb",
			want: "postgres://u@h/db?search_path=%22a%2Bb%22",
		},
		{
			name: "a CockroachDB URL takes the wire scheme and the quoting",
			url:  "cockroachdb://u@h/db?search_path=user",
			want: "postgres://u@h/db?search_path=%22user%22",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(convertPostgresWireURL(test.url), qt.Equals, test.want)
		})
	}
}
