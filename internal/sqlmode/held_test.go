package sqlmode_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sqlmode"
)

// A stored object keeps every mode that changes what its body does, and none
// of those that only decide how the server reads the text.
func TestHeld(t *testing.T) {
	tests := []struct {
		name, sqlMode, want string
	}{
		{name: "the server's list", sqlMode: "STRICT_TRANS_TABLES,NO_ZERO_DATE,NO_ENGINE_SUBSTITUTION",
			want: "STRICT_TRANS_TABLES,NO_ZERO_DATE,NO_ENGINE_SUBSTITUTION"},
		{name: "no mode", sqlMode: "", want: ""},
		{name: "lower case with spaces", sqlMode: " no_engine_substitution , strict_all_tables",
			want: "NO_ENGINE_SUBSTITUTION,STRICT_ALL_TABLES"},
		{name: "the reading modes left out", sqlMode: "ANSI_QUOTES,NO_ENGINE_SUBSTITUTION,NO_BACKSLASH_ESCAPES",
			want: "NO_ENGINE_SUBSTITUTION"},
		{name: "only reading modes", sqlMode: "ANSI_QUOTES", want: ""},
		{name: "a name twice", sqlMode: "NO_ZERO_DATE,no_zero_date", want: "NO_ZERO_DATE"},
		{name: "empty names", sqlMode: ",NO_ZERO_DATE,,", want: "NO_ZERO_DATE"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(sqlmode.Held(test.sqlMode), qt.Equals, test.want)
		})
	}
}

// Two modes run a body alike when they name the same modes; the lists are
// MySQL 26.10's and MariaDB 12.3's, as each stores a routine created under
// them.
func TestSame(t *testing.T) {
	tests := []struct {
		name, a, b string
		want       bool
	}{
		{name: "another order", a: "NO_ENGINE_SUBSTITUTION,STRICT_TRANS_TABLES", b: "STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION", want: true},
		{name: "another case", a: "no_engine_substitution", b: "NO_ENGINE_SUBSTITUTION", want: true},
		{name: "a reading mode on one side", a: "ANSI_QUOTES,NO_ENGINE_SUBSTITUTION", b: "NO_ENGINE_SUBSTITUTION", want: true},
		{name: "no mode on both sides", a: "", b: "", want: true},
		{name: "TRADITIONAL as MySQL stores it", a: "TRADITIONAL",
			b: "STRICT_TRANS_TABLES,STRICT_ALL_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,TRADITIONAL,NO_ENGINE_SUBSTITUTION", want: true},
		{name: "TRADITIONAL as MariaDB stores it", a: "TRADITIONAL",
			b: "STRICT_TRANS_TABLES,STRICT_ALL_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,TRADITIONAL,NO_AUTO_CREATE_USER,NO_ENGINE_SUBSTITUTION", want: true},
		{name: "a mode more", a: "NO_ENGINE_SUBSTITUTION", b: "NO_ENGINE_SUBSTITUTION,STRICT_TRANS_TABLES"},
		{name: "no mode against one", a: "", b: "NO_ENGINE_SUBSTITUTION"},
		{name: "the members of TRADITIONAL without it", a: "TRADITIONAL", b: "STRICT_TRANS_TABLES,STRICT_ALL_TABLES"},
		{name: "TRADITIONAL and a mode it does not set", a: "TRADITIONAL", b: "TRADITIONAL,ONLY_FULL_GROUP_BY"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(sqlmode.Same(test.a, test.b), qt.Equals, test.want)
			c.Assert(sqlmode.Same(test.b, test.a), qt.Equals, test.want)
		})
	}
}

// The session's reading modes join the held mode, so the statement is read
// in the spelling it was written in.
func TestForSession(t *testing.T) {
	tests := []struct {
		name, held, session, want string
	}{
		{name: "a default session", held: "NO_ENGINE_SUBSTITUTION",
			session: "STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION", want: "NO_ENGINE_SUBSTITUTION"},
		{name: "a session that reads double quotes as names", held: "NO_ENGINE_SUBSTITUTION",
			session: "ANSI_QUOTES,STRICT_ALL_TABLES", want: "NO_ENGINE_SUBSTITUTION,ANSI_QUOTES"},
		{name: "no mode held", held: "", session: "NO_BACKSLASH_ESCAPES", want: "NO_BACKSLASH_ESCAPES"},
		{name: "a held reading mode is the session's to decide", held: "ANSI_QUOTES,NO_ZERO_DATE",
			session: "STRICT_ALL_TABLES", want: "NO_ZERO_DATE"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(sqlmode.ForSession(test.held, test.session), qt.Equals, test.want)
		})
	}
}

// TestCheck_HappyPath accepts every mode a plan may create an object under:
// the defaults of both engines, the empty mode and a mode written in lower
// case with spaces.
func TestCheck_HappyPath(t *testing.T) {
	for _, sqlMode := range []string{
		"ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION",
		"STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO,NO_AUTO_CREATE_USER,NO_ENGINE_SUBSTITUTION",
		"",
		"traditional, ansi_quotes",
	} {
		t.Run(sqlMode, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(sqlmode.Check(sqlMode), qt.IsNil)
		})
	}
}

// TestCheck_FailurePath refuses a name no mode has, which would also break
// out of the literal a plan writes the mode in, and a mode that changes how
// the server reads a body.
func TestCheck_FailurePath(t *testing.T) {
	tests := []struct {
		name, sqlMode, wantErr string
	}{
		{name: "a quote", sqlMode: "NO_ZERO_DATE,X'", wantErr: `sql_mode "NO_ZERO_DATE,X'" names "X'", which is not a mode: .*`},
		{name: "a semicolon", sqlMode: "A;B", wantErr: `sql_mode "A;B" names "A;B", which is not a mode: .*`},
		{name: "a body mode", sqlMode: "NO_ZERO_DATE,pipes_as_concat", wantErr: `sql_mode "NO_ZERO_DATE,pipes_as_concat" includes PIPES_AS_CONCAT, .*`},
		{name: "a combination", sqlMode: "ANSI", wantErr: `sql_mode "ANSI" includes ANSI, .*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(sqlmode.Check(test.sqlMode), qt.ErrorMatches, test.wantErr)
		})
	}
}
