package assistsession_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/assistsession"
)

// sessionProbePassword is the secret the arguments below carry. It is a word
// that appears nowhere else in this tree, so a match is the password rather
// than a coincidence.
const sessionProbePassword = "hunter2correcthorse"

func TestAppend_ToolArgumentsDoNotCarryAPassword(t *testing.T) {
	// read_database takes a connection URL as a tool argument, and a tool
	// argument is written to the session file, which outlives the process and
	// which people are told to read later. The password must not be in it.
	//
	// The existing property in internal/agentapi covers the other channel: a
	// connection error must not echo the password into the conversation. This
	// covers the one that reaches the disk.
	c := qt.New(t)
	out := &bytes.Buffer{}
	stream := assistsession.NewStream(out, clock(time.Date(2026, time.August, 24, 12, 0, 0, 0, time.UTC)))

	c.Assert(stream.Append(assistsession.Record{
		Kind: assistsession.KindTool,
		Tool: "read_database",
		Arguments: json.RawMessage(
			`{"database_url":"postgres://ptah_user:` + sessionProbePassword +
				`@db.internal:5432/app?sslmode=require","schemas":["public"]}`),
	}), qt.IsNil)

	written := out.String()
	c.Assert(written, qt.Not(qt.Contains), sessionProbePassword,
		qt.Commentf("the session file carried the password: %s", written))
	c.Assert(written, qt.Contains, "ptah_user",
		qt.Commentf("the account is worth reading back; only the password goes"))
	c.Assert(written, qt.Contains, "db.internal:5432")
	c.Assert(written, qt.Contains, "public")
}

func TestAppend_RedactionReachesEverySink(t *testing.T) {
	// The mirror is what --format jsonl prints. A redaction that only reached
	// the file would put the password on the terminal and in whatever collected
	// that output instead.
	c := qt.New(t)
	store, root := newStore(c)
	mirror := &bytes.Buffer{}
	recorder, err := store.Create("session-1", assistsession.Record{Model: "a-model"},
		assistsession.NewStream(mirror, nil))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Assert(recorder.Close(), qt.IsNil) })

	c.Assert(recorder.Append(assistsession.Record{
		Kind:      assistsession.KindTool,
		Tool:      "read_database",
		Arguments: json.RawMessage(`{"database_url":"mysql://root:` + sessionProbePassword + `@127.0.0.1:3306/app"}`),
	}), qt.IsNil)

	saved, readErr := os.ReadFile(filepath.Join(root, ".ptah", "sessions", "session-1.jsonl")) // #nosec G304 -- this test's own temporary directory
	c.Assert(readErr, qt.IsNil)
	c.Assert(mirror.String(), qt.Not(qt.Contains), sessionProbePassword)
	c.Assert(string(saved), qt.Not(qt.Contains), sessionProbePassword)
}

// An address net/url cannot read keeps its password out of the record too: a
// go-sql-driver DSN and a password with a reserved character in it are the two
// shapes it refuses.
func TestAppend_RedactsAnAddressNetURLRefuses(t *testing.T) {
	tests := []struct {
		name string
		arg  string
		want string
	}{
		{name: "a DSN with a scheme", arg: "mysql://root:" + sessionProbePassword + "@tcp(127.0.0.1:3306)/app", want: "mysql://root:***@tcp(127.0.0.1:3306)/app"},
		{name: "a DSN with no scheme", arg: "my_root:" + sessionProbePassword + "@tcp(127.0.0.1:3306)/app", want: "my_root:***@tcp(127.0.0.1:3306)/app"},
		{name: "a # in a URL's password", arg: "postgres://root:a#" + sessionProbePassword + "@127.0.0.1/app", want: "postgres://root@127.0.0.1/app"},
		// net/url reads these and finds no password: host root, port 12345 and a
		// path, or user root, host a and a path.
		{name: "a / after a number in a URL's password", arg: "postgres://root:12345/" + sessionProbePassword + "@127.0.0.1/app", want: "postgres://root@127.0.0.1/app"},
		{name: "an @ and a / in a URL's password", arg: "postgres://root:a@b/" + sessionProbePassword + "@127.0.0.1/app", want: "postgres://root@127.0.0.1/app"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			out := &bytes.Buffer{}
			stream := assistsession.NewStream(out, clock(time.Date(2026, time.August, 24, 12, 0, 0, 0, time.UTC)))
			arguments, err := json.Marshal(map[string]string{"database_url": test.arg})
			c.Assert(err, qt.IsNil)

			c.Assert(stream.Append(assistsession.Record{Kind: assistsession.KindTool, Tool: "read_database", Arguments: arguments}), qt.IsNil)

			c.Assert(out.String(), qt.Not(qt.Contains), sessionProbePassword)
			c.Assert(out.String(), qt.Contains, test.want)
		})
	}
}

func TestAppend_LeavesArgumentsThatAreNotURLsAlone(t *testing.T) {
	// A record that quietly rewrote the model's arguments would misreport what
	// Ptah was asked to do, so only a URL carrying a password is touched.
	tests := []struct {
		name string
		args string
	}{
		{name: "prose with an at sign", args: `{"question":"who owns user@example.com?"}`},
		{name: "a URL with no credential", args: `{"database_url":"postgres://db.internal:5432/app"}`},
		{name: "a username and no password", args: `{"database_url":"postgres://ptah_user@db:5432/app"}`},
		{name: "an email address", args: `{"path":"docs/a@b.sql"}`},
		{name: "prose with a colon and an at sign", args: `{"question":"who owns a:b@example.com?"}`},
		{name: "a mail address with its scheme", args: `{"to":"mailto:me@example.com"}`},
		{name: "not an object", args: `"a bare string"`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			out := &bytes.Buffer{}
			stream := assistsession.NewStream(out, clock(time.Date(2026, time.August, 24, 12, 0, 0, 0, time.UTC)))

			c.Assert(stream.Append(assistsession.Record{
				Kind:      assistsession.KindTool,
				Tool:      "read_artifact",
				Arguments: json.RawMessage(test.args),
			}), qt.IsNil)

			record := make(map[string]any)
			c.Assert(json.Unmarshal([]byte(strings.TrimSpace(out.String())), &record), qt.IsNil)
			encoded, err := json.Marshal(record["arguments"])
			c.Assert(err, qt.IsNil)
			c.Assert(json.Compact(&bytes.Buffer{}, encoded), qt.IsNil)
			c.Assert(string(encoded), qt.Equals, test.args)
		})
	}
}

// A question, an answer, a tool's result and an endpoint's error are free text,
// and a database URL in one of them has other words around it.
func TestAppend_FreeTextDoesNotCarryAPassword(t *testing.T) {
	tests := []struct {
		name string
		// before and after are the address around the text to hide.
		before, value, after string
	}{
		{name: "a plain password", before: "postgres://app:", value: "Zq7KpXk9Lm", after: "@db.prod:5432/app"},
		{name: "reserved characters and a space", before: "postgres://app:", value: "Zq7K%x/p@ss k9Lm", after: "@db.prod:5432/app"},
		{name: "an escaped password", before: "mysql://app:", value: "Zq7K%2F%25k9Lm", after: "@db.prod/app"},
		{name: "a driver DSN", before: "app:", value: "Zq7K#k9Lm", after: "@tcp(db.prod:3306)/app"},
		{name: "a secret parameter", before: "libsql://db.prod/app?authToken=", value: "Zq7Kk9Lm", after: "&tls=1"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			out := &bytes.Buffer{}
			stream := assistsession.NewStream(out, clock(time.Date(2026, time.August, 24, 12, 0, 0, 0, time.UTC)))
			address, shown := test.before+test.value+test.after, test.before+"***"+test.after
			arguments, err := json.Marshal(map[string]string{"question": "is " + address + " reachable?"})
			c.Assert(err, qt.IsNil)

			c.Assert(stream.Append(assistsession.Record{
				Kind:      assistsession.KindAnswer,
				Text:      "Compare " + address + " with the models of bob@example.com.",
				Arguments: arguments,
				Result:    "refused: " + address + " is not configured",
				Error:     "the endpoint repeated \"" + address + "\" and stopped",
			}), qt.IsNil)

			c.Assert(out.String(), qt.Not(qt.Contains), "Zq7K")
			c.Assert(out.String(), qt.Not(qt.Contains), "k9Lm")
			var got assistsession.Record
			c.Assert(json.Unmarshal(out.Bytes(), &got), qt.IsNil)
			c.Assert(got.Text, qt.Equals, "Compare "+shown+" with the models of bob@example.com.")
			c.Assert(got.Result, qt.Equals, "refused: "+shown+" is not configured")
			c.Assert(got.Error, qt.Equals, "the endpoint repeated \""+shown+"\" and stopped")
			question := make(map[string]string)
			c.Assert(json.Unmarshal(got.Arguments, &question), qt.IsNil)
			c.Assert(question, qt.DeepEquals, map[string]string{"question": "is " + shown + " reachable?"})
		})
	}
}
