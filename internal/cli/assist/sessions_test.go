package assist_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"

	qt "github.com/frankban/quicktest"
)

// recordOne holds one conversation in a project, and returns its identifier.
func recordOne(c *qt.C, root, question, answer string) string {
	c.Helper()
	stub := &scripted{bodies: []string{
		toolAnswer("read_artifact", `{"artifact":"migrations"}`),
		textAnswer(answer),
	}}
	config := configHome(c, profileFor(endpoint(c, stub.handler())))

	_, _, err := converse(c, config, question+"\n/exit\n",
		"--workspace", root, "--migrations-dir", "./migrations", "--dialect", "postgres")
	c.Assert(err, qt.IsNil)

	files := sessionFiles(c, root)
	c.Assert(len(files) > 0, qt.IsTrue)
	return strings.TrimSuffix(files[len(files)-1], ".jsonl")
}

func TestSessionsList_ShowsWhatWasAsked(t *testing.T) {
	c := qt.New(t)
	root := workspace(c)
	id := recordOne(c, root, "what migrations are there?", "one pair")

	out, err := execute(c, configHome(c, profileFor("https://example.invalid/v1")),
		"sessions", "list", "--workspace", root)

	c.Assert(err, qt.IsNil)
	c.Assert(out, qt.Contains, id)
	c.Assert(out, qt.Contains, "what migrations are there?")
	c.Assert(out, qt.Contains, "1 request(s), 1 tool call(s) via local")
	c.Assert(out, qt.Contains, "ptah assist --resume")
}

func TestSessionsList_SaysWhenThereAreNone(t *testing.T) {
	c := qt.New(t)

	out, err := execute(c, configHome(c, profileFor("https://example.invalid/v1")),
		"sessions", "list", "--workspace", c.TempDir())

	c.Assert(err, qt.IsNil)
	c.Assert(out, qt.Contains, "No saved conversations in")
}

func TestSessionsShow_PrintsTheEvidenceAndTheAnswer(t *testing.T) {
	// The reason a session is worth keeping: the tool records say what Ptah
	// actually did, beside what the model said about it.
	c := qt.New(t)
	root := workspace(c)
	id := recordOne(c, root, "what is here?", "one migration pair")

	out, err := execute(c, configHome(c, profileFor("https://example.invalid/v1")),
		"sessions", "show", id, "--workspace", root)

	c.Assert(err, qt.IsNil)
	c.Assert(out, qt.Contains, "session "+id)
	c.Assert(out, qt.Contains, "model    a-model via local")
	c.Assert(out, qt.Contains, "> what is here?")
	c.Assert(out, qt.Contains, "ok       read_artifact")
	c.Assert(out, qt.Contains, "one migration pair")
	c.Assert(out, qt.Contains, "Ptah tools answered")
}

func TestSessionsShow_JSONIsTheRecordsThemselves(t *testing.T) {
	c := qt.New(t)
	root := workspace(c)
	id := recordOne(c, root, "what is here?", "one pair")

	out, err := execute(c, configHome(c, profileFor("https://example.invalid/v1")),
		"sessions", "show", id, "--workspace", root, "--format", "json")

	c.Assert(err, qt.IsNil)
	records := make([]map[string]any, 0)
	c.Assert(json.Unmarshal([]byte(out), &records), qt.IsNil)
	c.Assert(records[0]["type"], qt.Equals, "session")
	c.Assert(records[len(records)-1]["type"], qt.Equals, "answer")
}

func TestSessionsDelete_RemovesOne(t *testing.T) {
	c := qt.New(t)
	root := workspace(c)
	id := recordOne(c, root, "a question", "an answer")

	out, err := execute(c, configHome(c, profileFor("https://example.invalid/v1")),
		"sessions", "delete", id, "--workspace", root)

	c.Assert(err, qt.IsNil)
	c.Assert(out, qt.Contains, "Deleted")
	_, statErr := os.Stat(filepath.Join(root, ".ptah", "sessions", id+".jsonl"))
	c.Assert(os.IsNotExist(statErr), qt.IsTrue)
}

func TestSessionsDelete_JSONNamesWhatItRemoved(t *testing.T) {
	c := qt.New(t)
	root := workspace(c)
	id := recordOne(c, root, "a question", "an answer")

	out, err := execute(c, configHome(c, profileFor("https://example.invalid/v1")),
		"sessions", "delete", id[:len(id)-2], "--workspace", root, "--format", "json")

	c.Assert(err, qt.IsNil)
	var document map[string][]string
	c.Assert(json.Unmarshal([]byte(out), &document), qt.IsNil)
	c.Assert(document, qt.DeepEquals, map[string][]string{"removed": {id}})
	c.Assert(sessionFiles(c, root), qt.HasLen, 0)
}

func TestSessionsDelete_AnUnknownFormatRemovesNothing(t *testing.T) {
	c := qt.New(t)
	root := workspace(c)
	id := recordOne(c, root, "a question", "an answer")

	_, err := execute(c, configHome(c, profileFor("https://example.invalid/v1")),
		"sessions", "delete", id, "--workspace", root, "--format", "bogus")

	c.Assert(err, qt.ErrorMatches, `invalid --format value "bogus": expected text or json`)
	c.Assert(sessionFiles(c, root), qt.DeepEquals, []string{id + ".jsonl"})
}

// The width of a listing counts characters, and the document carries the whole
// line for a program to shorten.
func TestSessionsList_ShortensALongQuestionAtACharacter(t *testing.T) {
	c := qt.New(t)
	root := workspace(c)
	question := "a" + strings.Repeat("я", 90)
	recordOne(c, root, question, "an answer")
	home := configHome(c, profileFor("https://example.invalid/v1"))

	text, err := execute(c, home, "sessions", "list", "--workspace", root)
	c.Assert(err, qt.IsNil)
	document, err := execute(c, home, "sessions", "list", "--workspace", root, "--format", "json")
	c.Assert(err, qt.IsNil)

	c.Assert(utf8.ValidString(text), qt.IsTrue)
	c.Assert(text, qt.Contains, "    a"+strings.Repeat("я", 71)+"...\n")
	c.Assert(document, qt.Contains, `"first_request": "`+question+`"`)
}

func TestSessionsPrune_KeepsWhatIsRecent(t *testing.T) {
	// The control on the prune window: a session written moments ago must
	// survive the default retention, or the command is a delete-everything with
	// a friendlier name.
	c := qt.New(t)
	root := workspace(c)
	id := recordOne(c, root, "a question", "an answer")

	out, err := execute(c, configHome(c, profileFor("https://example.invalid/v1")),
		"sessions", "prune", "--workspace", root)

	c.Assert(err, qt.IsNil)
	c.Assert(out, qt.Contains, "Nothing older than")
	c.Assert(sessionFiles(c, root), qt.HasLen, 1)
	c.Assert(sessionFiles(c, root)[0], qt.Equals, id+".jsonl")
}

func TestSessions_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		wantErr string
	}{
		{
			name:    "a session that does not exist",
			args:    []string{"sessions", "show", "nope"},
			wantErr: `no such session: "nope"`,
		},
		{
			name:    "deleting one that does not exist",
			args:    []string{"sessions", "delete", "nope"},
			wantErr: `no such session: "nope"`,
		},
		{
			name:    "a prune window of zero",
			args:    []string{"sessions", "prune", "--older-than", "0s"},
			wantErr: `--older-than must be positive.*`,
		},
		{
			name:    "an unknown output format",
			args:    []string{"sessions", "list", "--format", "yaml"},
			wantErr: `invalid --format value "yaml": expected text or json`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			root := workspace(c)
			args := make([]string, 0, len(test.args)+2)
			args = append(args, test.args...)
			args = append(args, "--workspace", root)

			_, err := execute(c, configHome(c, profileFor("https://example.invalid/v1")), args...)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

// The question is what a person types, and the most likely place for a
// database URL with its password.
func TestSessions_ADatabaseURLInTheQuestionHasNoPassword(t *testing.T) {
	const typed = "s3cr%et/p@ss word"
	c := qt.New(t)
	root := workspace(c)
	id := recordOne(c, root,
		"Compare postgres://app:"+typed+"@db.prod:5432/app with the models.",
		"postgres://app:"+typed+"@db.prod:5432/app matches them.")
	config := configHome(c, profileFor("https://example.invalid/v1"))

	saved, err := os.ReadFile(filepath.Join(root, ".ptah", "sessions", id+".jsonl")) // #nosec G304 -- this test's own temporary directory
	c.Assert(err, qt.IsNil)
	listed, err := execute(c, config, "sessions", "list", "--workspace", root)
	c.Assert(err, qt.IsNil)
	shown, err := execute(c, config, "sessions", "show", id, "--workspace", root)
	c.Assert(err, qt.IsNil)

	for _, output := range []string{string(saved), listed, shown} {
		c.Assert(output, qt.Not(qt.Contains), "s3cr")
		c.Assert(output, qt.Not(qt.Contains), "ss word")
		c.Assert(output, qt.Contains, "Compare postgres://app:***@db.prod:5432/app with the models.")
	}
	c.Assert(shown, qt.Contains, "postgres://app:***@db.prod:5432/app matches them.")
}

func TestSessionsShowFiltersToolNameOnlyForText(t *testing.T) {
	c := qt.New(t)
	root := workspace(c)
	stub := &scripted{bodies: []string{
		toolAnswer(`read\u001b[H\u009btool`, `{}`),
		textAnswer("done"),
	}}
	home := configHome(c, profileFor(endpoint(c, stub.handler())))
	_, err := execute(c, home, "explain", "--workspace", root, "--migrations-dir", "./migrations", "--dialect", "postgres", "read")
	c.Assert(err, qt.IsNil)
	files := sessionFiles(c, root)
	c.Assert(files, qt.HasLen, 1)
	id := strings.TrimSuffix(files[0], ".jsonl")
	out, err := execute(c, home, "sessions", "show", id, "--workspace", root)
	c.Assert(err, qt.IsNil)
	c.Check(out, qt.Contains, "refused read[Htool")
	c.Check(out, qt.Not(qt.Contains), "\x1b")
	c.Check(out, qt.Not(qt.Contains), "\u009b")
	out, err = execute(c, home, "sessions", "show", id, "--workspace", root, "--format", "json")
	c.Assert(err, qt.IsNil)
	var records []map[string]any
	c.Assert(json.Unmarshal([]byte(out), &records), qt.IsNil)
	c.Assert(records[2]["tool"], qt.Equals, "read\x1b[H\u009btool")
}
