//go:build integration

package integration_test

import (
	"cmp"
	"database/sql"
	"os"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

const indexedOracleTable = "CREATE TABLE t (id NUMBER(10) PRIMARY KEY, a NUMBER(10), b VARCHAR2(20), d DATE, tz TIMESTAMP WITH TIME ZONE, " +
	"total NUMBER GENERATED ALWAYS AS (a * id) VIRTUAL);\n"

// TestSchemaApplyOracleIndexDefinitionChangeE2E changes an index and keeps its
// name. Oracle changes no key, direction or uniqueness of an index in place,
// so the plan drops the index and creates it, the server holds the declared
// one, and a second run plans nothing.
func TestSchemaApplyOracleIndexDefinitionChangeE2E(t *testing.T) {
	tests := []struct {
		name  string
		index string
		want  []string
	}{
		{name: "unique", index: "CREATE UNIQUE INDEX ix ON t (a)", want: []string{"UNIQUE A ASC"}},
		{name: "another column", index: "CREATE INDEX ix ON t (d)", want: []string{"NONUNIQUE D ASC"}},
		{name: "a column more", index: "CREATE INDEX ix ON t (a, b)", want: []string{"NONUNIQUE A ASC", "NONUNIQUE B ASC"}},
		{name: "a descending key", index: "CREATE INDEX ix ON t (a DESC)", want: []string{`NONUNIQUE "A" DESC`}},
		{name: "an expression", index: "CREATE INDEX ix ON t (UPPER(b) DESC, a)", want: []string{`NONUNIQUE UPPER("B") DESC`, "NONUNIQUE A ASC"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			account := newOracleRoutineAccountWithPrivileges(c, "CREATE VIEW")
			runOracleStatements(c, account, []string{strings.TrimSuffix(indexedOracleTable, ";\n"), "CREATE INDEX ix ON t (a)"})
			options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
			schema := writeDeclaredSchema(c, indexedOracleTable+test.index+";\n")

			applied := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--schema-file", schema, "--auto-approve")
			second := clirun.Run(c, clirun.Ptah, options, "schema", "compare", "--db-url", account.url, "--schema-file", schema, "--exit-code")

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", applied.Stderr))
			c.Assert(oracleIndexKeys(c, account.owner, "IX"), qt.DeepEquals, test.want)
			c.Assert(second.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", second.Stdout, second.Stderr))
			c.Assert(second.Stdout, qt.Contains, "No schema differences detected.")
		})
	}
}

// TestSchemaApplyOracleTypeChangeUnderIndexE2E changes the type of a column that
// an index has an expression over, once with the index gone from the file and
// once with other keys. Oracle answers ORA-30556 to the MODIFY while the index
// is there, so the plan drops it first.
func TestSchemaApplyOracleTypeChangeUnderIndexE2E(t *testing.T) {
	const wider = "CREATE TABLE t (id NUMBER(10) PRIMARY KEY, a NUMBER(10), b VARCHAR2(40), d DATE, tz TIMESTAMP WITH TIME ZONE, " +
		"total NUMBER GENERATED ALWAYS AS (a * id) VIRTUAL);\n"
	tests := []struct {
		name  string
		index string
		want  []string
	}{
		{name: "removed"},
		{name: "replaced", index: "CREATE INDEX ix ON t (d, LOWER(b));\n", want: []string{"NONUNIQUE D ASC", `NONUNIQUE LOWER("B") ASC`}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			account := newOracleRoutineAccountWithPrivileges(c, "CREATE VIEW")
			runOracleStatements(c, account, []string{strings.TrimSuffix(indexedOracleTable, ";\n"), "CREATE INDEX ix ON t (UPPER(b))"})
			options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

			applied := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--auto-approve",
				"--schema-file", writeDeclaredSchema(c, wider+test.index))

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(oracleTexts(c, account.owner, "SELECT TO_CHAR(char_length) FROM user_tab_columns WHERE table_name = 'T' AND column_name = 'B'"), qt.DeepEquals, []string{"40"})
			c.Assert(oracleIndexKeys(c, account.owner, "IX"), qt.DeepEquals, test.want)
		})
	}
}

// TestSchemaApplyOracleIndexExpressionChangeE2E changes a key from a column to a
// call that Oracle stores by its name, back again, and within a branch. Each is
// planned, and a second comparison finds nothing.
func TestSchemaApplyOracleIndexExpressionChangeE2E(t *testing.T) {
	tests := []struct{ name, from, to, want string }{
		{name: "a format", from: "d", to: "TO_CHAR(d, 'YYYY-MM')", want: `NONUNIQUE TO_CHAR("D",'YYYY-MM') ASC`},
		{name: "a format left out", from: "TO_CHAR(d, 'YYYY-MM')", to: "d", want: "NONUNIQUE D ASC"},
		{name: "a conversion", from: "b", to: "TO_NUMBER(b)", want: `NONUNIQUE TO_NUMBER("B") ASC`},
		{name: "a cast of a time zone", from: "CAST(tz AS DATE)", to: "tz", want: `NONUNIQUE SYS_EXTRACT_UTC("TZ") ASC`},
		{name: "a function in a branch", from: "CASE WHEN a = 1 THEN b END", to: "CASE WHEN a = 1 THEN UPPER(b) END", want: `NONUNIQUE CASE "A" WHEN 1 THEN UPPER("B") END  ASC`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			account := newOracleRoutineAccountWithPrivileges(c, "CREATE VIEW")
			runOracleStatements(c, account, []string{strings.TrimSuffix(indexedOracleTable, ";\n"), "CREATE INDEX ix ON t (" + test.from + ")"})
			options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
			schema := writeDeclaredSchema(c, indexedOracleTable+"CREATE INDEX ix ON t ("+test.to+");\n")

			applied := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--schema-file", schema, "--auto-approve")
			second := clirun.Run(c, clirun.Ptah, options, "schema", "compare", "--db-url", account.url, "--schema-file", schema, "--exit-code")

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", applied.Stderr))
			c.Assert(oracleIndexKeys(c, account.owner, "IX"), qt.DeepEquals, []string{test.want})
			c.Assert(second.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", second.Stdout, second.Stderr))
		})
	}
}

// TestSchemaApplyOracleFailedTypeChangeKeepsAnIndexE2E replaces a unique index
// beside a type change that Oracle refuses for the rows of the table. The index
// is over another column, so it is still there after the refusal.
func TestSchemaApplyOracleFailedTypeChangeKeepsAnIndexE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE VIEW")
	runOracleStatements(c, account, []string{
		"CREATE TABLE t (id NUMBER(10) PRIMARY KEY, a NUMBER(10), b VARCHAR2(20))",
		"CREATE UNIQUE INDEX ux ON t (UPPER(b))",
		"INSERT INTO t VALUES (1, 1, 'x')",
	})
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

	applied := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--auto-approve", "--schema-file",
		writeDeclaredSchema(c, "CREATE TABLE t (id NUMBER(10) PRIMARY KEY, a VARCHAR2(20), b VARCHAR2(20));\nCREATE UNIQUE INDEX ux ON t (LOWER(b));\n"))

	c.Assert(applied.ExitCode, qt.Equals, 2, qt.Commentf("stdout:\n%s", applied.Stdout))
	c.Assert(applied.Stderr, qt.Contains, "ORA-01439")
	c.Assert(oracleIndexKeys(c, account.owner, "UX"), qt.DeepEquals, []string{`UNIQUE UPPER("B") ASC`})
}

// TestSchemaCompareOracleUnchangedIndexE2E compares a schema with the indexes
// Oracle holds for its own statements. The server stores each expression in
// its own words, and lists a key over a TIMESTAMP WITH TIME ZONE column by a
// hidden column. None is planned as a change: where the two texts do not settle
// it, the command names the index and --exit-code does not count it.
func TestSchemaCompareOracleUnchangedIndexE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE VIEW")
	settled := []string{
		"CREATE INDEX i1 ON t (a DESC, b)",
		"CREATE INDEX i2 ON t (UPPER(b))",
		"CREATE INDEX i3 ON t (TRUNC(d, 'MM'))",
		"CREATE INDEX i4 ON t (CASE WHEN b = 'open' THEN id END)",
		"CREATE INDEX i5 ON t ((a + id) - 1)",
		"CREATE INDEX i6 ON t (NVL(a, -1) DESC, id)",
		"CREATE UNIQUE INDEX i7 ON t (CASE WHEN a > 0 AND a < 9 THEN id END)",
		"CREATE INDEX i9 ON t (tz)",
		"CREATE INDEX i10 ON t (tz DESC, a)",
		"CREATE INDEX i11 ON t (b, 1)",
		"CREATE INDEX i12 ON t (b, 0, a)",
		"CREATE INDEX i13 ON t (id, -1.50)",
		"CREATE INDEX i14 ON t (UPPER(b) DESC, 1)",
		"CREATE INDEX i15 ON t (d DESC, 0)",
		"CREATE INDEX i16 ON t (d, NULL)",
	}
	open := "CREATE INDEX i8 ON t (CASE WHEN a IN (1, 2) THEN id END)"
	runOracleStatements(c, account, append([]string{strings.TrimSuffix(indexedOracleTable, ";\n"), open}, settled...))
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
	schema := writeDeclaredSchema(c, indexedOracleTable+strings.Join(settled, ";\n")+";\n"+open+";\n")

	compared := clirun.Run(c, clirun.Ptah, options, "schema", "compare", "--db-url", account.url, "--schema-file", schema, "--exit-code")
	planned := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--schema-file", schema, "--dry-run")
	inspected := clirun.Run(c, clirun.Ptah, options, "schema", "inspect", "--db-url", account.url, "--format", "sql")
	roundTrip := clirun.Run(c, clirun.Ptah, options, "schema", "compare", "--db-url", account.url,
		"--schema-file", writeDeclaredSchema(c, inspected.Stdout), "--exit-code")

	c.Assert(compared.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", compared.Stdout, compared.Stderr))
	c.Assert(compared.Stdout, qt.Contains, "No schema differences detected, but 1 expression could not be compared:\n  index I8 on T\n")
	c.Assert(planned.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", planned.Stderr))
	c.Assert(planned.Stdout, qt.Not(qt.Contains), "INDEX")
	c.Assert(planned.Stderr, qt.Contains, "warning: expression not compared: index I8 on T;")
	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", inspected.Stderr))
	c.Assert(roundTrip.ExitCode, qt.Equals, 0, qt.Commentf("schema:\n%s\nstdout:\n%s", inspected.Stdout, roundTrip.Stdout))
}

// TestSchemaCompareOracleIndexOnASharedExpressionE2E compares indexes over an
// expression that another object of the table has too. Oracle 23 lists the key
// by the virtual column of that expression, or by the name of the extended
// statistic, and Oracle 21 creates no index beside such a virtual column
// (ORA-54018).
func TestSchemaCompareOracleIndexOnASharedExpressionE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountOn(c, dbtarget.OracleAdmin23, "CREATE VIEW")
	indexes := []string{"CREATE INDEX i1 ON t (a * id)", "CREATE INDEX i2 ON t (a * id, d)", "CREATE INDEX i3 ON t (LOWER(b))"}
	runOracleStatements(c, account, append([]string{
		strings.TrimSuffix(indexedOracleTable, ";\n"),
		"DECLARE n VARCHAR2(200); BEGIN n := DBMS_STATS.CREATE_EXTENDED_STATS(USER, 'T', '(LOWER(B))'); END;",
	}, indexes...))
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
	declared := indexedOracleTable + strings.Join(indexes, ";\n") + ";\n"

	compared := clirun.Run(c, clirun.Ptah, options, "schema", "compare", "--db-url", account.url, "--schema-file", writeDeclaredSchema(c, declared), "--exit-code")
	named := clirun.Run(c, clirun.Ptah, options, "schema", "compare", "--db-url", account.url,
		"--schema-file", writeDeclaredSchema(c, strings.Replace(declared, "i1 ON t (a * id)", "i1 ON t (total)", 1)), "--exit-code")
	changed := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url,
		"--schema-file", writeDeclaredSchema(c, strings.Replace(declared, "i1 ON t (a * id)", "i1 ON t (a + id)", 1)), "--dry-run")

	c.Assert(oracleTexts(c, account.owner, "SELECT column_name FROM user_ind_columns WHERE index_name = 'I1'"), qt.DeepEquals, []string{"TOTAL"})
	c.Assert(compared.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", compared.Stdout, compared.Stderr))
	c.Assert(compared.Stdout, qt.Contains, "No schema differences detected.")
	c.Assert(named.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", named.Stdout, named.Stderr))
	c.Assert(changed.Stdout, qt.Contains, "CREATE INDEX i1 ON t (a + id);")
}

// oracleIndexKeys lists the keys the server holds for an index, each with the
// uniqueness of the index, its column or expression and its direction.
func oracleIndexKeys(c *qt.C, owner *sql.DB, index string) []string {
	c.Helper()
	rows, err := owner.QueryContext(c.Context(), "SELECT i.uniqueness, ic.column_name, ic.descend, ie.column_expression "+
		"FROM user_indexes i JOIN user_ind_columns ic ON ic.index_name = i.index_name "+
		"LEFT JOIN user_ind_expressions ie ON ie.index_name = ic.index_name AND ie.column_position = ic.column_position "+
		"WHERE i.index_name = :1 ORDER BY ic.column_position", index)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(rows.Close(), qt.IsNil) }()
	var keys []string
	for rows.Next() {
		var uniqueness, column, direction string
		var expression sql.NullString
		c.Assert(rows.Scan(&uniqueness, &column, &direction, &expression), qt.IsNil)
		keys = append(keys, uniqueness+" "+cmp.Or(expression.String, column)+" "+direction)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return keys
}
