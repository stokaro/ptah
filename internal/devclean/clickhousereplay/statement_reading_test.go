package clickhousereplay_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/devclean/clickhousereplay"
	"ptah.run/internal/devclean/replay"
)

// clickHouseGuard is the ClickHouse replay guard before a session is read.
func clickHouseGuard(c *qt.C) replay.Guard {
	c.Helper()
	services := clickhousereplay.Services()
	c.Assert(services, qt.HasLen, 1)
	return services[0].Guard
}

// A block comment that holds no block comment reads the same to every reader,
// and the guard decides the statement around it.
func TestGuardValidate_HappyPathBlockComment(t *testing.T) {
	c := qt.New(t)
	err := clickHouseGuard(c).Validate(
		"CREATE TABLE ptah_dev.events (id UInt64) ENGINE = MergeTree /* sorted by id */ ORDER BY id",
		replay.Scope{Database: "ptah_dev"},
	)
	c.Assert(err, qt.IsNil)
}

// A statement whose tokens depend on whether a block comment nests is refused
// whatever it holds, and on a run that trusts its SQL too: a reader that ends
// the comment at the first */ reads a bare engine where the server reads the
// replica path after it.
func TestGuardValidate_FailurePathNestedBlockComment(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		trusted   bool
	}{
		{
			name: "replica path behind a comment that ends in a line comment",
			statement: "CREATE TABLE events (w DateTime, n UInt64) ENGINE = ReplicatedMergeTree /* /* */ -- */ " +
				"('/clickhouse/tables/01/prod_events', 'r2') ORDER BY w",
		},
		{
			name: "replica path behind a comment that hides a sorting key",
			statement: "CREATE TABLE events (id UInt64) ENGINE = ReplicatedMergeTree /* /* */ ORDER BY id */ " +
				"('/clickhouse/tables/01/prod_events', 'r2') ORDER BY id",
		},
		{
			name:      "local engine on a run that trusts its SQL",
			statement: "CREATE TABLE ptah_dev.events (id UInt64) ENGINE = MergeTree /* a /* b */ c */ ORDER BY id",
			trusted:   true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev", TrustedSQL: test.trusted})
			c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			c.Assert(err, qt.ErrorMatches,
				`clickhouse migration replay rejects nested block comment because ClickHouse ends a block comment that holds /\* at its matching \*/.*`)
		})
	}
}

// A carriage return inside a line comment does not end it: 26.11 and 24.10
// read the comment to the line feed. The guard reads it so too, and refuses
// the engine a reader that ends the comment at the carriage return takes for
// the opening of a block comment. A CRLF line ending reads the same either way.
func TestGuardValidate_FailurePathCarriageReturnInLineComment(t *testing.T) {
	tests := []struct {
		name      string
		statement string
	}{
		{
			name: "URL engine behind a carriage return in a dash comment",
			statement: "CREATE TABLE ptah_dev.t (id UInt64) ENGINE = -- x\r/*\n" +
				"URL('http://127.0.0.1:1/x', CSV) -- */ MergeTree ORDER BY id",
		},
		{
			name: "URL engine behind a carriage return in a double slash comment",
			statement: "CREATE TABLE ptah_dev.t (id UInt64) ENGINE = // x\r/*\n" +
				"URL('http://127.0.0.1:1/x', CSV) // */ MergeTree ORDER BY id",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev"})
			c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			c.Assert(err, qt.ErrorMatches, `clickhouse migration replay rejects URL table engine .*`)
		})
	}
}

// A line comment that ends in CRLF, and a heredoc whose tag every release
// line reads alike, read the same to every reader, and the guard decides the
// statement around them.
func TestGuardValidate_HappyPathLineEndingAndHeredoc(t *testing.T) {
	tests := []struct {
		name      string
		statement string
	}{
		{
			name:      "CRLF after a line comment",
			statement: "CREATE TABLE ptah_dev.t (id UInt64) -- sorted by id\r\nENGINE = MergeTree ORDER BY id",
		},
		{
			name:      "heredoc with a tag of letters",
			statement: "CREATE TABLE ptah_dev.t (id UInt64, s String DEFAULT $a$ x-y /* $a$) ENGINE = MergeTree ORDER BY id",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev"})
			c.Assert(err, qt.IsNil)
		})
	}
}

// ClickHouse 24.10 reads a heredoc tag of any characters but a dollar sign,
// where 26.11 reads `$a`, a minus and `b$`. A statement the two lines read
// apart is refused whatever it holds, and on a run that trusts its SQL too:
// on 24.10 the heredoc below hides the closing parenthesis and the URL engine
// after it, which 26.11 reads as a column default and a URL engine.
func TestGuardValidate_FailurePathHeredocTagOnlyOlderServersRead(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		trusted   bool
	}{
		{
			name: "tag with a hyphen",
			statement: "CREATE TABLE ptah_dev.t (id UInt64, s String DEFAULT $a-b$ /* $a-b$) " +
				"ENGINE = URL('http://127.0.0.1:1/x', CSV) -- */) ENGINE = MergeTree ORDER BY id",
		},
		{
			name: "tag with a space",
			statement: "CREATE TABLE ptah_dev.t (id UInt64, s String DEFAULT $a b$ /* $a b$) " +
				"ENGINE = URL('http://127.0.0.1:1/x', CSV) -- */) ENGINE = MergeTree ORDER BY id",
		},
		{
			name:      "local engine on a run that trusts its SQL",
			statement: "CREATE TABLE ptah_dev.t (id UInt64, s String DEFAULT $a-b$ x $a-b$) ENGINE = MergeTree ORDER BY id",
			trusted:   true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev", TrustedSQL: test.trusted})
			c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			c.Assert(err, qt.ErrorMatches,
				`clickhouse migration replay rejects heredoc tag because ClickHouse 24.10 reads a heredoc tag of any characters but a dollar sign, .*`)
		})
	}
}

// ClickHouse reads a left single quote as the start of a string literal that
// ends at the first right single quote, and a left double quote as the start
// of a name that ends at the first right double quote. The guard reads the
// /* inside either as text, and the URL engine after it as the server does.
func TestGuardValidate_FailurePathTypographicQuotes(t *testing.T) {
	tests := []struct {
		name      string
		statement string
	}{
		{
			name: "string literal",
			statement: "CREATE TABLE ptah_dev.t (id UInt64, s String DEFAULT \u2018/*\u2019) " +
				"ENGINE = URL('http://127.0.0.1:1/x', CSV) -- */) ENGINE = MergeTree ORDER BY id",
		},
		{
			name: "name",
			statement: "CREATE TABLE ptah_dev.t (\u201c/*\u201d String, y String) " +
				"ENGINE = URL('http://127.0.0.1:1/x', CSV) -- */ ) ENGINE = MergeTree ORDER BY y",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev"})
			c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			c.Assert(err, qt.ErrorMatches, `clickhouse migration replay rejects URL table engine because .*`)
		})
	}
}
