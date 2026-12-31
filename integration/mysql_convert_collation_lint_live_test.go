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
// place with writes allowed is told by the algorithm the linter prints for it. The
// linter keeps its generic warning, that writes can wait, for a table it does not
// judge as well.
const (
	alterCopies       = "copies the table"
	alterBlocksWrites = "writes wait"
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
		case "rewrite/set-not-null":
			if strings.Contains(finding.Message, "writes can wait") {
				verdicts[finding.Line-1] = alterBlocksWrites
			}
		case "rewrite/in-place-column-change":
			verdicts[finding.Line-1] = finding.Message
			for _, algorithm := range []string{alterUsual, alterNoCopy, alterRebuilds} {
				if strings.Contains(strings.ReplaceAll(finding.Message, "INPLACE, LOCK=NONE", "INPLACE with LOCK=NONE"), algorithm) {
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

// shapeAnswer is what a server holds a statement to be, and what the linter says of
// it. The zero value is a table the engine cannot declare.
type shapeAnswer struct{ held, said string }

// shapeChange is a table with something about it that decides how the server applies
// the statement, and the answers of the two engines.
type shapeChange struct {
	textChange
	mysql, mariadb shapeAnswer
}

// The statements the shapes are measured with, on the table %s.
const (
	convertToBin = "ALTER TABLE %s CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin"
	modifyToBin  = "ALTER TABLE %s MODIFY u VARCHAR(5) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin"
	widenText    = "ALTER TABLE %s MODIFY u VARCHAR(9)"
	setNotNull   = "ALTER TABLE %s MODIFY n INT NOT NULL"
	dropNotNull  = "ALTER TABLE %s MODIFY n INT"
	moveFirst    = "ALTER TABLE %s MODIFY n INT FIRST"
)

// shapeChanges are the tables whose shape decides, each as the statement, the
// definition after `id INT NOT NULL`, the table options, and the answers. A CONVERT
// TO is asked of a utf8mb4 and of a utf8mb3 table.
func shapeChanges() []shapeChange {
	const (
		plain  = ", n INT, u VARCHAR(5), PRIMARY KEY (id)"
		stored = ", g VARCHAR(5) AS (lower(u)) STORED"
	)
	copied := shapeAnswer{held: alterCopies, said: alterBlocksWrites}
	named := shapeAnswer{held: alterCopies, said: alterCopies}
	waits := shapeAnswer{held: alterBlocksWrites, said: alterBlocksWrites}
	usual := shapeAnswer{held: alterUsual, said: alterUsual}
	rebuilds := shapeAnswer{held: alterRebuilds, said: alterRebuilds}
	cautious := shapeAnswer{held: alterUsual, said: alterBlocksWrites}
	rows := []struct {
		name, alter, columns, options string
		mysql, mariadb                shapeAnswer
	}{
		{"a key over an expression", convertToBin, plain + ", KEY k ((lower(u)))", "", copied, shapeAnswer{}},
		{"no text but a key over an expression", convertToBin, ", n INT, KEY k ((cast(n AS CHAR(5))))", "", copied, shapeAnswer{}},
		{"a stored column", convertToBin, plain + stored, "", cautious, copied},
		{"a virtual column with a key", convertToBin, plain + ", g VARCHAR(5) AS (lower(u)) VIRTUAL, KEY k (g)", "", named, copied},
		{"a virtual number with a key", convertToBin, plain + ", g INT AS (n + 1) VIRTUAL, KEY k (g)", "", cautious, cautious},
		{"MyISAM", convertToBin, plain, " ENGINE=MyISAM", copied, copied},
		{"MyISAM and no text", convertToBin, ", n INT", " ENGINE=MyISAM", copied, copied},
		{"MEMORY", convertToBin, plain, " ENGINE=MEMORY", copied, copied},
		{"Aria", convertToBin, plain, " ENGINE=Aria", shapeAnswer{}, copied},
		{"no text", convertToBin, ", n INT", "", usual, usual},
		{"LONGTEXT", convertToBin, ", u LONGTEXT", "", waits, usual},
		{"LONGTEXT with a key", convertToBin, ", u LONGTEXT, KEY k (u(3))", "", named, named},
		{"partitioned by the column", convertToBin, ", u VARCHAR(5)", " PARTITION BY KEY (u) PARTITIONS 2", copied, cautious},
		{"a hash key", convertToBin, plain + ", UNIQUE KEY k (n) USING HASH", "", shapeAnswer{}, copied},
		{"system versioning", convertToBin, plain, " WITH SYSTEM VERSIONING", shapeAnswer{}, cautious},

		{"a new collation, a key over an expression", modifyToBin, plain + ", KEY k ((lower(u)))", "", usual, shapeAnswer{}},
		{"a new collation, a stored column", modifyToBin, plain + stored, "", usual, usual},
		{"a new collation, MyISAM", modifyToBin, plain, " ENGINE=MyISAM", copied, copied},
		{"a new collation, partitioned by the column", modifyToBin, ", u VARCHAR(5)", " PARTITION BY KEY (u) PARTITIONS 2", copied, cautious},
		{"wider, MyISAM", widenText, plain, " ENGINE=MyISAM", copied, copied},
		{"wider, partitioned by the column", widenText, ", u VARCHAR(5)", " PARTITION BY KEY (u) PARTITIONS 2", usual, usual},
		{"wider, a hash key", widenText, plain + ", UNIQUE KEY k (n) USING HASH", "", shapeAnswer{}, copied},

		{"NOT NULL", setNotNull, plain, "", shapeAnswer{held: alterUsual, said: alterRebuilds}, rebuilds},
		{"NOT NULL, a full-text key", setNotNull, plain + ", FULLTEXT KEY k (u)", "", copied, waits},
		{"NOT NULL, a spatial key", setNotNull, plain + ", p POINT NOT NULL, SPATIAL KEY k (p)", "", waits, waits},
		{"NOT NULL, a stored column", setNotNull, plain + stored, "", cautious, copied},
		{"NOT NULL, MyISAM", setNotNull, plain, " ENGINE=MyISAM", copied, copied},
		{"NOT NULL, a foreign key", setNotNull, plain + ", UNIQUE KEY k (id), FOREIGN KEY (n) REFERENCES %[1]s (id)", "",
			shapeAnswer{held: alterUsual, said: alterRebuilds}, rebuilds},
		{"NOT NULL, a TIMESTAMP", "ALTER TABLE %s MODIFY at TIMESTAMP NOT NULL", ", at TIMESTAMP NULL", "", cautious, copied},
		{"NOT NULL dropped from the only unique key", dropNotNull, ", n INT NOT NULL, UNIQUE KEY k (n)", "", copied, copied},
		{"moved, a full-text key", moveFirst, plain + ", FULLTEXT KEY k (u)", "", copied, waits},
	}
	defaults := []string{"utf8mb4 COLLATE utf8mb4_unicode_ci", "utf8mb3 COLLATE utf8mb3_unicode_ci"}
	var found []shapeChange
	for _, row := range rows {
		charsets := defaults[:1]
		if row.alter == convertToBin {
			charsets = defaults
		}
		for _, charset := range charsets {
			table := fmt.Sprintf("s%d", len(found)+1)
			create := "CREATE TABLE " + table + " (id INT NOT NULL" + strings.ReplaceAll(row.columns, "%[1]s", table) + ") DEFAULT CHARSET " + charset + row.options
			found = append(found, shapeChange{mysql: row.mysql, mariadb: row.mariadb,
				textChange: textChange{name: row.name + ", " + charset, table: table, create: create, alter: fmt.Sprintf(row.alter, table)}})
		}
	}
	return found
}

// TestTableShapeLint_ClaimsNoWritesTheServerHoldsBackLive holds the linter to the
// server where the table, and not the changed column, decides: a key over an
// expression, a generated column, the storage engine, the partitioning. Where the
// server copies the table or holds writes back, the linter warns. A change in place
// that the linter does not judge keeps the generic warning.
func TestTableShapeLint_ClaimsNoWritesTheServerHoldsBackLive(t *testing.T) {
	servers := []struct {
		engine dbtarget.Engine
		probes []alterProbe
		answer func(shapeChange) shapeAnswer
	}{
		{engine: dbtarget.MySQLAdmin, probes: mysqlAlterProbes, answer: func(change shapeChange) shapeAnswer { return change.mysql }},
		{engine: dbtarget.MariaDBAdmin, probes: mariadbAlterProbes, answer: func(change shapeChange) shapeAnswer { return change.mariadb }},
	}
	for _, server := range servers {
		t.Run(server.engine.String(), func(t *testing.T) {
			c := qt.New(t)
			var changes []textChange
			var answers []shapeAnswer
			for _, shape := range slices.DeleteFunc(shapeChanges(), func(shape shapeChange) bool { return server.answer(shape) == (shapeAnswer{}) }) {
				changes, answers = append(changes, shape.textChange), append(answers, server.answer(shape))
			}
			verdicts := lintVerdicts(c, server.engine, changes)
			conn := connectDevDialect(c, dbtarget.Scratch(c, server.engine))
			for i, change := range changes {
				got := shapeAnswer{held: serverVerdict(c, conn, change, server.probes), said: verdicts[i]}
				c.Check(got, qt.Equals, answers[i], qt.Commentf("%s: %s; %s", change.name, change.create, change.alter))
			}
		})
	}
}
