//go:build integration

package integration_test

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/dbtarget"
)

// The verdicts of a server and of the linter on one ALTER TABLE. A change in
// place with writes allowed is told by the algorithm the linter prints for it.
const (
	alterCopies       = "copies the table"
	alterBlocksWrites = "in place, and writes wait"
	alterUsual        = "(INPLACE with LOCK=NONE on MySQL, INSTANT on MariaDB)"
	alterNoCopy       = "(NOCOPY with LOCK=NONE)"
	alterRebuilds     = "(INPLACE with LOCK=NONE)"
)

// alterProbe is a clause that asks a server for a way to run a statement, and
// what its acceptance says.
type alterProbe struct{ clause, verdict string }

var (
	mysqlAlterProbes = []alterProbe{
		{clause: "ALGORITHM=INPLACE, LOCK=NONE", verdict: alterUsual},
		{clause: "ALGORITHM=INPLACE", verdict: alterBlocksWrites},
	}
	mariadbAlterProbes = []alterProbe{
		{clause: "ALGORITHM=INSTANT, LOCK=NONE", verdict: alterUsual},
		{clause: "ALGORITHM=NOCOPY, LOCK=NONE", verdict: alterNoCopy},
		{clause: "ALGORITHM=INPLACE, LOCK=NONE", verdict: alterRebuilds},
		{clause: "ALGORITHM=INPLACE", verdict: alterBlocksWrites},
	}
)

// textChange is one table and the statement that changes its text column u.
type textChange struct{ name, table, create, alter string }

// textChanges are the changes of the collation, and of utf8mb3 to utf8mb4 with
// and without a change of the collation's name, over each column type and key
// shape both engines accept.
func textChanges() []textChange {
	const columns = "(id INT NOT NULL, u %s COLLATE %s %s%s) DEFAULT CHARSET %s COLLATE %s"
	keys := map[string]string{
		"no key": ", PRIMARY KEY (id)", "a key": ", PRIMARY KEY (id), KEY k (u)", "a prefix key": ", PRIMARY KEY (id), KEY k (u(3))",
		"a full-text key": ", PRIMARY KEY (id), FULLTEXT KEY k (u)", "the primary key": ", PRIMARY KEY (u)",
		"a composite primary key": ", PRIMARY KEY (id, u)", "a prefix primary key": ", PRIMARY KEY (u(3))",
		"the only unique key": ", UNIQUE KEY k (u)", "a unique key beside the primary one": ", PRIMARY KEY (id), UNIQUE KEY k (u)",
	}
	text := []string{"no key", "a prefix key", "a full-text key", "a prefix primary key"}
	whole := []string{"no key", "a key", "the primary key", "a composite primary key", "the only unique key", "a unique key beside the primary one"}
	types := []struct {
		column string
		keys   []string
	}{
		{column: "VARCHAR(10)", keys: slices.Concat(whole, text[1:])},
		{column: "CHAR(10)", keys: slices.Concat(whole, text[1:])},
		{column: "TEXT", keys: text},
		{column: "ENUM('a', 'b')", keys: whole},
	}
	changes := []struct{ name, charset, collation, statement string }{
		{"CONVERT to another collation", "utf8mb4", "utf8mb4_unicode_ci", "ALTER TABLE %[1]s CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin"},
		{"MODIFY to another collation", "utf8mb4", "utf8mb4_unicode_ci", "ALTER TABLE %[1]s MODIFY u %[2]s COLLATE utf8mb4_bin NOT NULL"},
		{"CONVERT from utf8mb3", "utf8mb3", "utf8mb3_unicode_ci", "ALTER TABLE %[1]s CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin"},
		{"CONVERT from utf8mb3 under the same name", "utf8mb3", "utf8mb3_bin", "ALTER TABLE %[1]s CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin"},
		{"MODIFY from utf8mb3", "utf8mb3", "utf8mb3_unicode_ci", "ALTER TABLE %[1]s MODIFY u %[2]s CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL"},
	}
	var found []textChange
	for _, change := range changes {
		for _, typ := range types {
			// A MODIFY of an ENUM compares its member list, which other rules judge.
			if strings.HasPrefix(change.name, "MODIFY") && strings.HasPrefix(typ.column, "ENUM") {
				continue
			}
			for _, key := range typ.keys {
				table := fmt.Sprintf("t%d", len(found)+1)
				found = append(found, textChange{
					name: change.name + ", " + typ.column + ", " + key, table: table,
					create: "CREATE TABLE " + table + " " + fmt.Sprintf(columns, typ.column, change.collation, "NOT NULL", keys[key], change.charset, change.collation),
					alter:  fmt.Sprintf(change.statement, table, typ.column),
				})
			}
		}
	}
	return found
}

// serverVerdict asks the server for each probe in turn, over a new table each
// time, and answers what the first one it accepts says.
func serverVerdict(c *qt.C, conn *dbschema.DatabaseConnection, change textChange, probes []alterProbe) string {
	c.Helper()
	for _, probe := range probes {
		rebuildExec(c, conn, "DROP TABLE IF EXISTS "+change.table)
		rebuildExec(c, conn, change.create)
		_, err := conn.ExecContext(c.Context(), change.alter+", "+probe.clause)
		if err == nil {
			return probe.verdict
		}
		c.Assert(err, qt.ErrorMatches, `(?s).*is not supported.*`, qt.Commentf("%s, %s", change.alter, probe.clause))
	}
	return alterCopies
}

// lintVerdicts lints the statement of each change, one a line, against the tables
// they change, and answers what the linter says of each.
func lintVerdicts(c *qt.C, engine dbtarget.Engine, changes []textChange) []string {
	c.Helper()
	var creates, alters strings.Builder
	for _, change := range changes {
		creates.WriteString(change.create + ";\n")
		alters.WriteString(change.alter + ";\n")
	}
	dir := c.TempDir()
	writeLintE2EFile(c, dir, "1.sql", creates.String())
	writeLintE2EFile(c, dir, "2.sql", alters.String())
	var report struct {
		Findings []struct {
			Rule    string `json:"rule"`
			Line    int    `json:"line"`
			Message string `json:"message"`
		} `json:"findings"`
	}
	out := runPtahStdout(c, "migrations", "lint", "--migrations-dir", dir, "--dir-format", "atlas",
		"--dev-url", dbtarget.Scratch(c, engine), "--latest", "1", "--fail-on", "none", "--format", "json")
	c.Assert(json.Unmarshal(out, &report), qt.IsNil, qt.Commentf("%s", out))
	verdicts := make([]string, len(changes))
	for _, finding := range report.Findings {
		if finding.Line == 0 {
			continue
		}
		switch finding.Rule {
		case "rewrite/convert-charset", "rewrite/alter-column-type":
			verdicts[finding.Line-1] = alterCopies
		case "locking/blocking-alter-table":
			verdicts[finding.Line-1] = alterBlocksWrites
		case "rewrite/in-place-column-change":
			verdicts[finding.Line-1] = finding.Message
			for _, algorithm := range []string{alterUsual, alterNoCopy, alterRebuilds} {
				if strings.Contains(finding.Message, "with writes allowed "+algorithm) {
					verdicts[finding.Line-1] = algorithm
				}
			}
		}
	}
	return verdicts
}

// TestTextChangeLint_SaysWhatTheServerAnswersLive compares the linter with the
// server on every change of a collation or of utf8mb3 to utf8mb4: whether the
// server takes ALGORITHM=INPLACE, whether it takes LOCK=NONE beside it, and the
// strongest algorithm it takes. A change in place that holds writes back keeps
// the generic blocking warning. It takes the administrative accounts, because
// cleaning the dev database needs global privileges.
func TestTextChangeLint_SaysWhatTheServerAnswersLive(t *testing.T) {
	servers := []struct {
		engine dbtarget.Engine
		probes []alterProbe
	}{
		{engine: dbtarget.MySQLAdmin, probes: mysqlAlterProbes},
		{engine: dbtarget.MariaDBAdmin, probes: mariadbAlterProbes},
	}
	for _, server := range servers {
		t.Run(server.engine.String(), func(t *testing.T) {
			c := qt.New(t)
			changes := textChanges()
			verdicts := lintVerdicts(c, server.engine, changes)
			conn := connectDevDialect(c, dbtarget.Scratch(c, server.engine))
			seen := make(map[string]bool)
			for i, change := range changes {
				held := serverVerdict(c, conn, change, server.probes)
				seen[held] = true
				c.Check(verdicts[i], qt.Equals, held, qt.Commentf("%s: %s", change.name, change.alter))
			}
			c.Assert(seen, qt.HasLen, len(server.probes)+1, qt.Commentf("the shapes reach every verdict: %v", seen))
		})
	}
}
