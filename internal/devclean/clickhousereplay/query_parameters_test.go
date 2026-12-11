package clickhousereplay_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/devclean/replay"
)

// A SET that gives the session a query parameter is refused, in any case,
// spaced or not, quoted or not, and among other assignments, on a run that
// trusts its SQL too: the server puts the value into a later statement after
// the guard has read it.
func TestGuardValidate_FailurePathQueryParameterSet(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		trusted   bool
	}{
		{name: "one parameter", statement: "SET param_d = 'victim'"},
		{name: "without spaces", statement: "SET param_d='victim'"},
		{name: "upper case", statement: "SET PARAM_D = 'victim'"},
		{name: "a quoted name", statement: "SET `param_d` = 'victim'"},
		{name: "after another setting", statement: "SET max_threads = 1, param_t = 'prod'"},
		{name: "on a trusted run", statement: "SET param_d = 'victim'", trusted: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev", TrustedSQL: test.trusted})

			c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			c.Assert(err, qt.ErrorMatches, `clickhouse migration replay rejects query parameter SET because the server puts `+
				`the value into each later statement's \{name:Type\} placeholder after the guard reads it, so a later `+
				`statement acts on what the value names; write the names and values into the statement in place of the placeholders`)
		})
	}
}

// A query parameter after another setting is refused whatever that setting's
// value is: the guard reads the SET's names after each comma outside a
// parenthesis, so a number the lexer splits where the server reads one, a
// list, a string holding a comma and a name with no value, which 26.11 reads
// as set to true, all leave the next name where the guard meets it. Each row
// is a value and a quoting of the parameter's name after it.
func TestGuardValidate_FailurePathQueryParameterSetAfterAValue(t *testing.T) {
	values := []string{
		"max_threads = 1e-100", "max_threads = 0x2000", "max_threads = 0b101", "max_threads = 1_000",
		"max_threads = .5", "max_threads = -inf", "max_threads = 0x1.8p3", "max_threads = 1E+3",
		"max_threads = [1, 2]", "max_threads = (1, 2)", "max_threads = 'a, b'", "max_threads",
	}
	names := []string{"param_t", "`param_t`", `"param_t"`, "PARAM_T"}
	for _, value := range values {
		for _, name := range names {
			t.Run(value+" then "+name, func(t *testing.T) {
				c := qt.New(t)

				err := clickHouseGuard(c).Validate("SET "+value+", "+name+" = 'prod'", replay.Scope{Database: "ptah_dev"})

				c.Assert(err, qt.ErrorIs, replay.ErrRefused)
				c.Assert(err, qt.ErrorMatches, `clickhouse migration replay rejects query parameter SET because .*`)
			})
		}
	}
}

// A statement that holds a query parameter placeholder is refused wherever
// the placeholder stands and wherever its value would come from, on a trusted
// run too. A materialized view runs its query as it is created, so a
// placeholder in it is refused as well.
func TestGuardValidate_FailurePathQueryParameter(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		trusted   bool
	}{
		{name: "TRUNCATE", statement: "TRUNCATE TABLE {d:Identifier}.{t:Identifier}"},
		{name: "DROP", statement: "DROP TABLE {d:Identifier}.{t:Identifier} SYNC"},
		{name: "INSERT", statement: "INSERT INTO {d:Identifier}.prod VALUES (1)"},
		{name: "ALTER DELETE", statement: "ALTER TABLE {d:Identifier}.prod DELETE WHERE 1"},
		{name: "ALTER DROP PARTITION", statement: "ALTER TABLE {d:Identifier}.prod DROP PARTITION tuple()"},
		{name: "CREATE TABLE", statement: "CREATE TABLE {d:Identifier}.made (x Int32) ENGINE = MergeTree ORDER BY x"},
		{name: "RENAME", statement: "RENAME TABLE local_t TO {d:Identifier}.x"},
		{name: "spaced", statement: "TRUNCATE TABLE { d : Identifier }.prod"},
		{
			name:      "with its values in the statement's settings",
			statement: "TRUNCATE TABLE {d:Identifier}.{t:Identifier} SETTINGS param_d = 'victim', param_t = 'prod'",
		},
		{name: "a plain view's name", statement: "CREATE VIEW {d:Identifier}.v AS SELECT 1"},
		{
			name:      "a materialized view's query",
			statement: "CREATE MATERIALIZED VIEW ptah_dev.mv TO ptah_dev.t AS SELECT x FROM {d:Identifier}.src",
		},
		{name: "on a trusted run", statement: "TRUNCATE TABLE {d:Identifier}.prod", trusted: true},
		// The server refuses the next three with code 62, but each holds a name and
		// a colon after the brace, and the guard reads them as placeholders.
		{name: "a name and a colon before a literal", statement: "ALTER TABLE ptah_dev.t UPDATE m = {a: 1} WHERE k = 1"},
		{name: "a backticked name", statement: "TRUNCATE TABLE {`d`:Identifier}.prod"},
		{name: "a number before a colon", statement: "ALTER TABLE ptah_dev.t UPDATE m = {1: 2} WHERE k = 1"},
		{name: "a comment between the name and the colon", statement: "TRUNCATE TABLE {d /* c */ : Identifier}.prod"},
		{name: "the target of an INSERT with map rows", statement: "INSERT INTO {d:Identifier}.t VALUES ({'a': 1})"},
		{name: "the column list of an INSERT", statement: "INSERT INTO ptah_dev.t ({c:Identifier}) VALUES (1)"},
		{name: "the query of an INSERT", statement: "INSERT INTO ptah_dev.t SELECT x FROM {d:Identifier}.prod"},
		{
			name: "a query after settings, past an alias named values",
			statement: "INSERT INTO ptah_dev.t SETTINGS max_threads = 1 SELECT x FROM ptah_dev.s values " +
				"WHERE x IN (SELECT x FROM {d:Identifier}.prod)",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev", TrustedSQL: test.trusted})

			c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			c.Assert(err, qt.ErrorMatches, `clickhouse migration replay rejects query parameter because the server fills in `+
				`the \{name:Type\} placeholder after it parses the statement, .*`)
		})
	}
}

// A plain view stores its query with the placeholder in it, and the server
// fills it in when the view is read; a brace inside a string is text; a SET of
// ordinary settings gives the session no parameter; and the rows of an INSERT,
// which the server reads with the input format, hold maps and objects. A brace
// with no name and colon after it is no placeholder: measured on both lines,
// the server refuses a Map literal, {'a': 1}, and {} with a syntax error
// (code 62), so the guard leaves the statement to the server.
func TestGuardValidate_HappyPathQueryParameter(t *testing.T) {
	tests := []struct {
		name      string
		statement string
	}{
		{name: "a plain view's query", statement: "CREATE VIEW ptah_dev.v AS SELECT x FROM ptah_dev.t WHERE x = {p:Int32}"},
		{name: "a replaced view's query", statement: "CREATE OR REPLACE VIEW ptah_dev.v AS SELECT x FROM {d:Identifier}.prod"},
		{name: "a brace in a string", statement: "INSERT INTO ptah_dev.t VALUES ('{d:Identifier}')"},
		{name: "ordinary settings", statement: "SET max_threads = 1, mutations_sync = 2"},
		{name: "a map in VALUES rows", statement: "INSERT INTO ptah_dev.seed (id, m) VALUES (1, {'tier': 1})"},
		{name: "objects in JSONEachRow rows", statement: `INSERT INTO ptah_dev.seed (id, m) FORMAT JSONEachRow {"id": 2, "m": {"b": 2}}`},
		{
			name:      "a map in VALUES rows after settings",
			statement: "INSERT INTO TABLE ptah_dev.seed SETTINGS async_insert = 0, max_threads = 1 VALUES (1, {'tier': 1})",
		},
		{name: "a Map literal in an ALTER UPDATE", statement: "ALTER TABLE ptah_dev.t UPDATE settings = {'a': 1} WHERE k = 1"},
		{
			name:      "a Map literal in a DEFAULT",
			statement: "CREATE TABLE ptah_dev.t (k UInt8, m Map(String, UInt8) DEFAULT {'d': 7}) ENGINE = MergeTree ORDER BY k",
		},
		{name: "a Map literal in a SELECT", statement: "INSERT INTO ptah_dev.t SELECT 1, {'a': 1}"},
		{name: "an empty brace", statement: "INSERT INTO ptah_dev.t SELECT 1, {}"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := typedSessionGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev"})

			c.Assert(err, qt.IsNil)
		})
	}
}
