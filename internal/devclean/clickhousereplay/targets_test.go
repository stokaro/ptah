package clickhousereplay_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/devclean/replay"
)

// A statement that drops, empties, replaces or renames a table of another
// database is refused in every spelling ClickHouse takes: a list, IF EXISTS or
// IF EMPTY before a name, and REPLACE TABLE. So is a view whose TO stands
// behind a refresh dependency called to or as, and an INSERT behind a WITH
// alias called insert.
func TestGuardValidate_FailurePathWriteOutsideTheDevDatabase(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		target    string
	}{
		{name: "second table of a DROP list", statement: "DROP TABLE a, production.audit", target: "production.audit"},
		{name: "second view of a DROP list", statement: "DROP VIEW a, production.v", target: "production.v"},
		{name: "second dictionary of a DROP list", statement: "DROP DICTIONARY a, production.d", target: "production.d"},
		{name: "DROP IF EMPTY", statement: "DROP TABLE IF EMPTY production.audit", target: "production.audit"},
		{name: "DROP IF EXISTS IF EMPTY", statement: "DROP TABLE IF EXISTS IF EMPTY production.audit", target: "production.audit"},
		{
			name:      "DROP list with a UUID clause",
			statement: "DROP TABLE a UUID '11111111-2222-3333-4444-555555555555', production.audit",
			target:    "production.audit",
		},
		{name: "DROP INDEX", statement: "DROP INDEX IF EXISTS i ON production.audit", target: "production.audit"},
		{name: "TRUNCATE IF EXISTS", statement: "TRUNCATE TABLE IF EXISTS production.audit", target: "production.audit"},
		{name: "TRUNCATE IF EXISTS without TABLE", statement: "TRUNCATE IF EXISTS production.audit", target: "production.audit"},
		{name: "TRUNCATE IF EMPTY", statement: "TRUNCATE TABLE IF EMPTY production.audit SYNC", target: "production.audit"},
		{
			name:      "REPLACE TABLE",
			statement: "REPLACE TABLE production.audit (id UInt64) ENGINE = MergeTree ORDER BY id",
			target:    "production.audit",
		},
		{
			name: "REPLACE DICTIONARY",
			statement: "REPLACE DICTIONARY production.d (id UInt64) PRIMARY KEY id SOURCE(NULL()) " +
				"LAYOUT(FLAT()) LIFETIME(0)",
			target: "production.d",
		},
		{name: "RENAME IF EXISTS destination", statement: "RENAME TABLE IF EXISTS a TO production.b", target: "production.b"},
		{name: "RENAME IF EXISTS source", statement: "RENAME IF EXISTS production.a TO b", target: "production.a"},
		{
			name:      "IF EXISTS before the second source",
			statement: "RENAME TABLE a TO b, IF EXISTS production.c TO d",
			target:    "production.c",
		},
		{
			name:      "RENAME DICTIONARY IF EXISTS",
			statement: "RENAME DICTIONARY IF EXISTS a TO production.b",
			target:    "production.b",
		},
		{
			name:      "quoted names after IF EXISTS",
			statement: "DROP TABLE IF EXISTS `production`.`audit`",
			target:    "production.audit",
		},
		{
			name:      "second pair of an EXCHANGE",
			statement: "EXCHANGE TABLES a AND b, c AND production.d",
			target:    "production.d",
		},
		{
			name: "view behind a dependency called to, appending",
			statement: "CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 YEAR DEPENDS ON to APPEND TO production.t " +
				"AS SELECT 1",
			target: "production.t",
		},
		{
			name:      "view behind a dependency called to",
			statement: "CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 YEAR DEPENDS ON to TO production.t AS SELECT 1",
			target:    "production.t",
		},
		{
			name: "view behind a dependency called as",
			statement: "CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 YEAR DEPENDS ON as APPEND TO production.t " +
				"AS SELECT 1",
			target: "production.t",
		},
		{
			name:      "INSERT behind aliases called insert and into",
			statement: "WITH 1 AS insert, (SELECT 1 AS into) AS s INSERT INTO production.audit SELECT 1",
			target:    "production.audit",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev"})

			c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			c.Assert(err, qt.ErrorMatches,
				`clickhouse migration replay rejects cross-database target "`+test.target+`" .*`)
		})
	}
}

// A DROP, TRUNCATE, RENAME or EXCHANGE whose list of names the guard cannot
// read to its end is refused, since a name it does not read may be another
// database's.
func TestGuardValidate_FailurePathUnreadTarget(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		verb      string
	}{
		{name: "list that ends in a comma", statement: "DROP TABLE a,", verb: "DROP"},
		{name: "words after the list", statement: "DROP TABLE a PERMANENTLY", verb: "DROP"},
		{name: "IF EXISTS and no name", statement: "TRUNCATE TABLE IF EXISTS", verb: "TRUNCATE"},
		{name: "REPLACE with no name", statement: "REPLACE TABLE (id UInt64) ENGINE = Memory", verb: "REPLACE"},
		{name: "REPLACE of another object", statement: "REPLACE VIEW v AS SELECT 1", verb: "REPLACE"},
		{name: "RENAME with no TO", statement: "RENAME TABLE a b", verb: "RENAME"},
		{name: "EXCHANGE with no AND", statement: "EXCHANGE TABLES a TO b", verb: "EXCHANGE"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev"})

			c.Assert(err, qt.ErrorIs, replay.ErrRefused)
			c.Assert(err, qt.ErrorMatches,
				`clickhouse migration replay rejects `+test.verb+` with a target the guard cannot read because .*`)
		})
	}
}

// The same statements on tables of the dev database replay, qualified with it
// or not, and so does a table called if.
func TestGuardValidate_HappyPathWriteInTheDevDatabase(t *testing.T) {
	tests := []struct {
		name      string
		statement string
	}{
		{name: "DROP list", statement: "DROP TABLE a, ptah_dev.b"},
		{name: "DROP VIEW list", statement: "DROP VIEW IF EXISTS v, ptah_dev.w SYNC"},
		{name: "DROP DICTIONARY list", statement: "DROP DICTIONARY d, ptah_dev.e"},
		{name: "DROP IF EMPTY", statement: "DROP TABLE IF EMPTY ptah_dev.t"},
		{name: "DROP of a table called if", statement: "DROP TABLE if, a"},
		{name: "DROP INDEX", statement: "DROP INDEX IF EXISTS i ON ptah_dev.t"},
		{name: "TRUNCATE IF EXISTS", statement: "TRUNCATE TABLE IF EXISTS ptah_dev.t"},
		{name: "TRUNCATE without TABLE", statement: "TRUNCATE IF EXISTS t"},
		{name: "TRUNCATE IF EMPTY", statement: "TRUNCATE TABLE IF EMPTY t SYNC"},
		{name: "REPLACE TABLE", statement: "REPLACE TABLE ptah_dev.t (id UInt64) ENGINE = MergeTree ORDER BY id"},
		{name: "RENAME IF EXISTS", statement: "RENAME TABLE IF EXISTS a TO ptah_dev.b, IF EXISTS c TO d"},
		{name: "EXCHANGE", statement: "EXCHANGE TABLES a AND ptah_dev.b, c AND d"},
		{
			name: "view behind a dependency called to",
			statement: "CREATE MATERIALIZED VIEW ptah_dev.mv REFRESH EVERY 1 YEAR DEPENDS ON to APPEND TO ptah_dev.t " +
				"AS SELECT 1",
		},
		{name: "INSERT behind an alias called insert", statement: "WITH 1 AS insert INSERT INTO ptah_dev.t SELECT 1"},
		{
			name: "view query behind WITH naming a table to",
			statement: "CREATE MATERIALIZED VIEW mv ENGINE = MergeTree ORDER BY x " +
				"AS WITH 1 AS one SELECT to.x AS x FROM t AS to",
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

// A run that trusts its SQL writes to another database, in each of these
// spellings as in any other.
func TestGuardValidate_HappyPathWriteOutsideOnATrustedRun(t *testing.T) {
	tests := []struct {
		name      string
		statement string
	}{
		{name: "DROP list", statement: "DROP TABLE a, production.audit"},
		{name: "TRUNCATE IF EXISTS", statement: "TRUNCATE TABLE IF EXISTS production.audit"},
		{name: "RENAME IF EXISTS", statement: "RENAME TABLE IF EXISTS a TO production.b"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := clickHouseGuard(c).Validate(test.statement, replay.Scope{Database: "ptah_dev", TrustedSQL: true})
			c.Assert(err, qt.IsNil)
		})
	}
}

// The server's reading of a DROP list has to name the same targets as the
// guard's.
func TestSessionGuardValidate_FailurePathServerReadsOtherTargets(t *testing.T) {
	c := qt.New(t)
	var sent []string

	err := sessionGuard(c, printingServer{printed: "DROP TABLE a, c", sent: &sent}).
		Validate("DROP TABLE a, b", replay.Scope{Database: "ptah_dev"})

	c.Assert(err, qt.ErrorIs, replay.ErrRefused)
	c.Assert(err, qt.ErrorMatches,
		`.* the server reads the targets \["a" "c"\] where the guard reads \["a" "b"\]; write the names it drops, .*`)
}
