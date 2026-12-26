package clickhousereplay_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/devclean/replay"
)

// REPLACE DICTIONARY takes the same check of its source as CREATE
// DICTIONARY. Neither a dictionary called source nor a key column called
// source hides the SOURCE clause: measured on 26.12, each of these three
// contacted the address when the replay ran it.
func TestGuardValidate_FailurePathDictionarySource(t *testing.T) {
	const source = " SOURCE(HTTP(url 'http://h/x' format 'CSV')) LAYOUT(FLAT()) LIFETIME(0)"
	tests := []struct {
		name      string
		statement string
	}{
		{
			name:      "REPLACE DICTIONARY",
			statement: "REPLACE DICTIONARY d (id UInt64, v String) PRIMARY KEY id" + source,
		},
		{
			name:      "dictionary called source",
			statement: "CREATE DICTIONARY ptah_dev.source (null UInt64, v String) PRIMARY KEY null" + source,
		},
		{
			name:      "key column called source",
			statement: "CREATE DICTIONARY d (source UInt64, id UInt64) PRIMARY KEY source, id" + source,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev"})

			c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			c.Assert(err, qt.ErrorMatches, `clickhouse migration replay rejects HTTP dictionary source because .*`)
		})
	}
}

// A dictionary with a NULL source loads from nothing and replays.
func TestGuardValidate_HappyPathDictionarySource(t *testing.T) {
	tests := []struct {
		name      string
		statement string
	}{
		{
			name: "REPLACE DICTIONARY",
			statement: "REPLACE DICTIONARY d (id UInt64) PRIMARY KEY id SOURCE(NULL()) " +
				"LAYOUT(FLAT()) LIFETIME(0)",
		},
		{
			name: "key column called source",
			statement: "CREATE DICTIONARY d (id UInt64, source String) PRIMARY KEY source SOURCE(NULL()) " +
				"LAYOUT(FLAT()) LIFETIME(0)",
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

// KILL and MOVE act on the whole server, and are refused on every run.
func TestGuardValidate_FailurePathServerWork(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		operation string
		trusted   bool
	}{
		{name: "KILL QUERY", statement: "KILL QUERY WHERE 1", operation: "KILL"},
		{name: "KILL MUTATION", statement: "KILL MUTATION WHERE database = 'production'", operation: "KILL"},
		{name: "KILL on a trusted run", statement: "KILL QUERY WHERE 1", operation: "KILL", trusted: true},
		{name: "MOVE USER", statement: "MOVE USER u TO local_directory", operation: "MOVE"},
		{name: "MOVE on a trusted run", statement: "MOVE ROLE r TO local_directory", operation: "MOVE", trusted: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := clickHouseGuard(c).Validate(test.statement,
				replay.Scope{Database: "ptah_dev", TrustedSQL: test.trusted})

			c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			c.Assert(err, qt.ErrorMatches, `clickhouse migration replay rejects `+test.operation+` because it .*`)
		})
	}
}

// A first word, or an object a CREATE, ALTER or DROP acts on, that the guard
// does not know is refused.
func TestGuardValidate_FailurePathUnknownStatement(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		operation string
	}{
		{name: "COPY", statement: "COPY production.t TO STDOUT", operation: "COPY statement"},
		{name: "WATCH", statement: "WATCH v", operation: "WATCH statement"},
		{name: "a word no server reads", statement: "frobnicate the server", operation: "FROBNICATE statement"},
		{name: "a quoted word", statement: "'SELECT' 1", operation: "'SELECT' statement"},
		{name: "an unknown object", statement: "CREATE SECRET s", operation: "CREATE SECRET"},
		{name: "an unknown object to drop", statement: "DROP ALL HYPOTHETICAL INDEXES", operation: "DROP ALL"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev"})

			c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			c.Assert(err, qt.ErrorMatches, `clickhouse migration replay rejects `+test.operation+
				` because the guard does not know what it does, .*`)
		})
	}
}

// A run that trusts its SQL sends a statement the guard does not know, and a
// server object that ROW POLICY is one of.
func TestGuardValidate_HappyPathUnknownStatementOnATrustedRun(t *testing.T) {
	tests := []struct {
		name      string
		statement string
	}{
		{name: "COPY", statement: "COPY t TO STDOUT"},
		{name: "a row policy in one word", statement: "CREATE POLICY p ON t USING 1"},
		{name: "a masking policy", statement: "CREATE MASKING POLICY p ON t UPDATE x = 0 TO u"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev", TrustedSQL: true})
			c.Assert(err, qt.IsNil)
		})
	}
}

// The one-word spellings of row policies and settings profiles, and masking
// policies, are server objects as the two-word spellings are.
func TestGuardValidate_FailurePathServerObjectInOneWord(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		operation string
		trusted   bool
	}{
		{name: "CREATE POLICY", statement: "CREATE POLICY p ON production.t USING 0", operation: "CREATE POLICY"},
		{name: "DROP POLICY", statement: "DROP POLICY p ON production.t", operation: "DROP POLICY"},
		{name: "ALTER PROFILE", statement: "ALTER PROFILE p SETTINGS max_threads = 1", operation: "ALTER PROFILE"},
		{
			name:      "settings profile on a trusted run",
			statement: "CREATE PROFILE p",
			operation: "CREATE PROFILE",
			trusted:   true,
		},
		{
			name:      "CREATE MASKING POLICY",
			statement: "CREATE MASKING POLICY p ON production.t UPDATE x = 0 TO u",
			operation: "CREATE MASKING POLICY",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := clickHouseGuard(c).Validate(test.statement,
				replay.Scope{Database: "ptah_dev", TrustedSQL: test.trusted})

			c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			c.Assert(err, qt.ErrorMatches, `clickhouse migration replay rejects `+test.operation+` because .*`)
		})
	}
}

// A table whose structure, and with CLONE whose rows, come from a table of
// another database is refused wherever the AS stands after the name.
func TestGuardValidate_FailurePathSourceTableOfAnotherDatabase(t *testing.T) {
	const uuid = " UUID '11111111-2222-3333-4444-555555555555'"
	tests := []struct {
		name      string
		statement string
	}{
		{name: "CLONE AS", statement: "CREATE TABLE c CLONE AS production.events ENGINE = MergeTree ORDER BY id"},
		{name: "UUID before AS", statement: "CREATE TABLE c" + uuid + " AS production.events ENGINE = Memory"},
		{name: "UUID before CLONE AS", statement: "CREATE TABLE c" + uuid + " CLONE AS production.events ENGINE = Memory"},
		{name: "EMPTY AS", statement: "CREATE TABLE c EMPTY AS production.events ENGINE = Memory"},
		{name: "engine before AS", statement: "CREATE TABLE c ENGINE = MergeTree ORDER BY id AS production.events"},
		{name: "comment before AS", statement: "CREATE TABLE c COMMENT 'x' CLONE AS production.events ENGINE = Memory"},
		{name: "REPLACE TABLE CLONE AS", statement: "REPLACE TABLE c CLONE AS production.events ENGINE = Memory"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev"})

			c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			c.Assert(err, qt.ErrorMatches,
				`clickhouse migration replay rejects production\.events outside the dev database because .*`)
		})
	}
}

// REPLACE TEMPORARY TABLE makes a temporary table, which is refused on every
// run as CREATE TEMPORARY TABLE is.
func TestGuardValidate_FailurePathReplaceTemporaryTable(t *testing.T) {
	tests := []struct {
		name    string
		trusted bool
	}{
		{name: "untrusted"},
		{name: "trusted", trusted: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := clickHouseGuard(c).Validate("REPLACE TEMPORARY TABLE t (id UInt64) ENGINE = Memory",
				replay.Scope{Database: "ptah_dev", TrustedSQL: test.trusted})

			c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			c.Assert(err, qt.ErrorMatches, `clickhouse migration replay rejects TEMP object because .*`)
		})
	}
}

// A CHECK reads every part of what it checks, so it stays in the dev
// database as any other read does.
func TestGuardValidate_FailurePathCheckOutsideTheDevDatabase(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		target    string
	}{
		{name: "CHECK TABLE", statement: "CHECK TABLE production.audit", target: "production.audit"},
		{name: "CHECK DATABASE", statement: "CHECK DATABASE production", target: `production\.\*`},
		{name: "CHECK ALL TABLES", statement: "CHECK ALL TABLES", target: `\*\.\*`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev"})

			c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			c.Assert(err, qt.ErrorMatches, `clickhouse migration replay rejects cross-database target "`+
				test.target+`" because .*`)
		})
	}
}

// The statements the guard knows replay where they stay in the dev database.
func TestGuardValidate_HappyPathKnownStatement(t *testing.T) {
	tests := []struct {
		name      string
		statement string
	}{
		{name: "CLONE AS a table of the dev database", statement: "CREATE TABLE c CLONE AS ptah_dev.events ENGINE = MergeTree ORDER BY id"},
		{name: "AS a table by name", statement: "CREATE TABLE c UUID '11111111-2222-3333-4444-555555555555' AS events ENGINE = Memory"},
		{name: "a query in parentheses", statement: "(SELECT 1) UNION ALL (SELECT 2)"},
		{name: "a query that begins with FROM", statement: "FROM events SELECT id"},
		{name: "CHECK TABLE", statement: "CHECK TABLE ptah_dev.events"},
		{name: "CHECK GRANT", statement: "CHECK GRANT SELECT ON ptah_dev.events"},
		{name: "SHOW", statement: "SHOW TABLES"},
		{name: "DESCRIBE", statement: "DESCRIBE TABLE events"},
		{name: "EXISTS", statement: "EXISTS TABLE events"},
		{name: "OPTIMIZE", statement: "OPTIMIZE TABLE ptah_dev.events FINAL"},
		{name: "DELETE", statement: "DELETE FROM ptah_dev.events WHERE id = 1"},
		{name: "UPDATE", statement: "UPDATE events SET v = 1 WHERE id = 1"},
		{name: "a transaction", statement: "BEGIN TRANSACTION"},
		{name: "START TRANSACTION", statement: "START TRANSACTION"},
		{name: "COMMIT", statement: "COMMIT"},
		{name: "ROLLBACK", statement: "ROLLBACK"},
		{name: "a view with a definer", statement: "CREATE DEFINER = u SQL SECURITY DEFINER VIEW v AS SELECT 1"},
		{name: "a view with SQL SECURITY", statement: "CREATE OR REPLACE SQL SECURITY INVOKER VIEW v AS SELECT 1"},
		{name: "a skipping index", statement: "CREATE INDEX i ON events (id) TYPE minmax"},
		{name: "a query that begins with a tuple", statement: "CREATE TABLE c ENGINE = Memory AS SELECT (1, 2) AS t"},
		{
			name:      "a query that begins with WITH",
			statement: "CREATE TABLE c ENGINE = Memory AS WITH (SELECT 1) AS x SELECT x AS y",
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
