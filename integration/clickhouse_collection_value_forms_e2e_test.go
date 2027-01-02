//go:build integration

package integration_test

import (
	"fmt"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/chnamedcollection"
)

// collectionValues are texts ClickHouse takes as the value of a key of a named
// collection, and collectionNonValues ones it refuses.
var (
	collectionValues = []string{
		"5", "-5", "+5", "- 5", "-\n5", "- /* c */ 5", "-- c\n5", "5 /* c */", "007", "00", "-0", "18446744073709551616", "1_000", "-1_000",
		"5.", "5.25", ".5", "-.5", "- .5", "+.5", ".5_5", "1_000.5", "1e5", "1E+5", "-1.5e-3", "5.e3", ".5e3", "1_0e1_0",
		"0x1F", "0X1f", "-0x1F", "- 0x1F", "+0x1F", "0x1F_FF", "0x1e5", "0x1.", "0x1.8", "0x1.8p3", "0x1p-2", "0X1P+3", "0b101", "-0b101", "0b1_0",
		"inf", "-inf", "+inf", "- inf", "INF", "infinity", "-Infinity", "nan", "-NaN", "true", "TRUE", "False", "null", "NULL",
		"''", "'a'", "'it''s'", `'it\'s'`, `'a\\'`, `'\x41\n\0\z\N'`, `'\xZZ'`, "'a\nb'", "'a, b = c'", "'a' /* c */", "‘a’", "‘it's, b’",
		"$$a$$", "$$it's, b$$", "$$$$", "$t$a$t$", "$t$a$$b$t$", "x'41'", "X'4'", "x''", "b'0101'", "B''",
		"disk(type = 's3', key = 'a')", "disk(type = disk(type = 's3'))",
	}
	collectionNonValues = []string{
		"hunter2", "a5", "_1", "default", "value", "ab-cd", "a.b", "a b", `"a"`, "`a`", "“a”", "*", "$x", "$t$a", "127.0.0.1", "truee", "nan5",
		"- -5", "-(5)", "(5)", "5 5", "5s", "1e", "1_", "1__000", "1_.5", "1._5", "1e_5", "1e5.5", "0 x1F", "0x", "0xZZ", "0x.8", "0x1_", "0x1p", "0B101", "0b102", "0o17",
		"-true", "-NULL", "true false", "'a' 'b'", "$$a$$ $$b$$", "'a'b", "-'a'", "e'a'", "x'zz'", "x '41'", "x'41''42'", "b'012'", `'\x4'`,
		"[1]", "(1, 2)", "map('a', 1)", "now()", "1 + 1", "1::String", "DATE '2020-01-01'", "DISK(type = 's3')", "disk(type = 's3') 'a'",
	}
)

// statementsWith are statement with each of values in its place, as a migration
// states them and as the replay guard shows them to the server.
func statementsWith(statement string, values []string) (written, shown []string) {
	for _, value := range values {
		written = append(written, fmt.Sprintf(statement, value))
		shown = append(shown, chnamedcollection.WithoutValues(written[len(written)-1]))
	}
	return written, shown
}

// TestCollectionValueFormsE2E asks the server which of the texts it takes as the
// value of a key, in a creation and in a change, and asks the same of the statement
// without its values, which is what the replay guard shows the server. The two
// answers are one. A checkpoint then replays a migration with every value the
// server takes.
func TestCollectionValueFormsE2E(t *testing.T) {
	for _, line := range clickHouseLines {
		t.Run(line.name, func(t *testing.T) {
			c := qt.New(t)
			run := newServerObjectRun(c, line.engine, "DROP NAMED COLLECTION IF EXISTS P_source")
			run.env = append(run.env, "PTAH_TRUST_REPLAY_SQL=1")
			conn := connectDevDialect(c, run.url)
			taken := func(statements []string) []string {
				var read []string
				c.Assert(conn.QueryRowContext(c.Context(), "SELECT arrayFilter(q -> isNotNull(formatQueryOrNull(q)), ?)", statements).Scan(&read), qt.IsNil)
				return read
			}
			flags := []string{"", " OVERRIDABLE", " NOT OVERRIDABLE"}
			items := make([]string, len(collectionValues))
			for i, value := range collectionValues {
				items[i] = fmt.Sprintf("k%d = %s%s", i, value, flags[i%len(flags)])
			}
			for _, statement := range []string{"CREATE NAMED COLLECTION c AS a = %s, b = 1", "CREATE NAMED COLLECTION c AS a = %s NOT OVERRIDABLE", "ALTER NAMED COLLECTION c SET a = %s DELETE b"} {
				written, shown := statementsWith(statement, collectionValues)
				c.Assert(taken(written), qt.DeepEquals, written)
				c.Assert(taken(shown), qt.DeepEquals, shown)
				written, shown = statementsWith(statement, collectionNonValues)
				c.Assert(taken(written), qt.HasLen, 0)
				c.Assert(taken(shown), qt.HasLen, 0)
			}

			run.file(c, "migrations/0000000001_init.up.sql", "CREATE NAMED COLLECTION P_source AS "+strings.Join(items, ",\n")+";\n")
			run.file(c, "migrations/0000000001_init.down.sql", "DROP NAMED COLLECTION P_source;\n")
			squashed := run.ptah(c, "migrations", "checkpoint", "--migrations-dir", "migrations", "--shadow-db", run.url, "--dry-run")
			c.Assert(squashed.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", squashed.Stdout, squashed.Stderr))
			c.Assert(squashed.Stdout, qt.Contains, run.text("CREATE NAMED COLLECTION P_source AS k0 = $PTAH_SECRET_COLLECTION_"))
		})
	}
}

// TestRefusedCollectionValueIsNotLoggedE2E replays a migration whose value is no
// literal: an unquoted secret, which the server reads as a name. The server logs
// every statement it is sent, a refused one as well, so the guard refuses the
// migration over a question that does not hold the secret.
func TestRefusedCollectionValueIsNotLoggedE2E(t *testing.T) {
	for _, line := range clickHouseLines {
		t.Run(line.name, func(t *testing.T) {
			c := qt.New(t)
			run := newServerObjectRun(c, line.engine)
			run.env = append(run.env, "PTAH_TRUST_REPLAY_SQL=1")
			secret := run.text("P_hunter2")
			run.file(c, "migrations/0000000001_init.down.sql", "DROP NAMED COLLECTION P_source;\n")
			// A # and a word of the statement are part of a secret nobody quoted.
			for _, before := range []string{"", "ab#", "ab,", "ab--", "ab NOT ", "1 OVERRIDABLE "} {
				run.file(c, "migrations/0000000001_init.up.sql", "CREATE NAMED COLLECTION P_source AS password = "+before+secret+";\n")

				squashed := run.ptah(c, "migrations", "checkpoint", "--migrations-dir", "migrations", "--shadow-db", run.url, "--dry-run")

				c.Assert(squashed.ExitCode, qt.Equals, 2, qt.Commentf("%s\n%s\n%s", before, squashed.Stdout, squashed.Stderr))
				c.Assert(squashed.Stderr, qt.Contains, "ClickHouse could not print the statement back")
				c.Assert(squashed.Stdout+squashed.Stderr, qt.Not(qt.Contains), secret)
			}
			conn := connectDevDialect(c, run.url)
			rebuildExec(c, conn, "SYSTEM FLUSH LOGS")
			var logged, asked uint64
			c.Assert(conn.QueryRowContext(c.Context(), "SELECT countIf(position(query, ?) > 0 AND query NOT LIKE '%countIf%'), countIf(position(query, ?) > 0) FROM system.query_log",
				secret, run.text("NAMED COLLECTION P_source AS password")).Scan(&logged, &asked), qt.IsNil)
			c.Assert(asked > 0, qt.IsTrue)
			c.Assert(logged, qt.Equals, uint64(0))
		})
	}
}
