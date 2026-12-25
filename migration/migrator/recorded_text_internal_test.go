package migrator

// White-box testing required: the length a text is cut at follows what a
// driver adds to it, and the exported API shows only that a server accepted
// the write.

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
)

func TestShortenedLiteral(t *testing.T) {
	tests := []struct {
		name string
		text string
		want string
	}{
		{name: "empty", text: "", want: ""},
		{name: "as long as the limit", text: "12345678", want: "12345678"},
		{name: "one byte over", text: "123456789", want: "12345678... (1 more bytes)"},
		{name: "quotes count twice", text: strings.Repeat("'", 5), want: strings.Repeat("'", 4) + "... (1 more bytes)"},
		{name: "a character is not cut", text: "1234567é", want: "1234567... (2 more bytes)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(shortenedLiteral(test.text, 10), qt.Equals, test.want)
		})
	}
}

// Two recorded texts, the longest recorded hashes and the rest of the write
// fit the text ClickHouse parses by default.
func TestRecordedLimits_FitAClickHouseStatement(t *testing.T) {
	c := qt.New(t)
	text := recordedText(strings.Repeat("'", 1<<20))
	args := []any{text, text, strings.Repeat("h", recordedHashesLimit)}
	c.Assert(inlinedStatementLength(strings.Repeat("q", 4096), args) < 262144, qt.IsTrue)
}

func TestRecordsHashes(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		length  int
		want    bool
	}{
		{name: "the limit on ClickHouse", dialect: "clickhouse", length: recordedHashesLimit, want: true},
		{name: "over the limit on ClickHouse", dialect: "clickhouse", length: recordedHashesLimit + 1, want: false},
		{name: "over the limit on PostgreSQL", dialect: "postgres", length: recordedHashesLimit + 1, want: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(recordsHashes(revisionTableFor(test.dialect), make([]byte, test.length)), qt.Equals, test.want)
		})
	}
}
