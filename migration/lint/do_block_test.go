package lint_test

import (
	"fmt"
	"slices"
	"strconv"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/migration/lint"
	"ptah.run/migration/migrationfile"
)

// postgresFindings lints one up migration of the Atlas layout holding sql, with
// no dev database, so a statement the parser cannot read is reported.
func postgresFindings(c *qt.C, sql string) []lint.Finding {
	c.Helper()
	findings, err := lint.LintFS(c.Context(), builtintest.Runtime(), routineFS(sql), lint.Options{
		DirFormat: migrationfile.DirFormatAtlas,
		Dialect:   "postgres",
		Unparsed:  lint.UnparsedAll,
	})
	c.Assert(err, qt.IsNil)
	return findings
}

// rulesByLine is each finding's rule and line, in the order lint reports them.
func rulesByLine(findings []lint.Finding) []string {
	rules := make([]string, 0, len(findings))
	for _, finding := range findings {
		rules = append(rules, finding.Rule+" "+strconv.Itoa(finding.Line))
	}
	return rules
}

// TestLintFS_JudgesAStatementOfADOBlock reports a statement a DO block runs as
// it reports the same statement written directly, on the statement's own line.
func TestLintFS_JudgesAStatementOfADOBlock(t *testing.T) {
	for _, test := range []struct{ name, direct, block string }{
		{"DROP TABLE", "\n\nDROP TABLE users;", "DO $$\nBEGIN\nDROP TABLE users;\nEND $$;"},
		{"a block with no final semicolon", "\n\nDROP TABLE users;", "DO $$\nBEGIN\nDROP TABLE users;\nEND $$"},
		{"DROP COLUMN in a branch", "\n\nALTER TABLE users DROP COLUMN email;", "DO $$ BEGIN\nIF EXISTS (SELECT 1) THEN\nALTER TABLE users DROP COLUMN email;\nEND IF; END $$;"},
		{"a DELETE in a loop", "\n\nDELETE FROM users;", "DO $$ BEGIN FOR i IN 1..2\nLOOP\nDELETE FROM users;\nEND LOOP; END $$;"},
		{"a TRUNCATE in a handler", "\n\nTRUNCATE users;", "DO $$ BEGIN NULL;\nEXCEPTION WHEN others THEN\nTRUNCATE users; END $$;"},
		{"the literal of an EXECUTE", "\nDROP TABLE users;", "DO $$ BEGIN\nEXECUTE 'DROP TABLE users'; END $$;"},
		{"a column type", "\nALTER TABLE users ALTER COLUMN id TYPE bigint;", "DO $$ BEGIN\nALTER TABLE users ALTER COLUMN id TYPE bigint; END $$;"},
		{"a block behind other statements", "\n\n\n\nDROP TABLE users;", "SELECT 1;\n\nDO $$\nBEGIN\nDROP TABLE users;\nEND $$;"},
		{"a literal of an EXECUTE behind other statements", "\n\n\nDROP TABLE users;", "SELECT 1;\nSELECT 2;\nDO $$ BEGIN\nEXECUTE 'DROP TABLE users'; END $$;"},
		{"a drop of a table the file created", "CREATE TABLE scratch (id int);\nDROP TABLE scratch;", "CREATE TABLE scratch (id int);\nDO $$ BEGIN DROP TABLE scratch; END $$;"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(rulesByLine(postgresFindings(c, test.block)), qt.DeepEquals, rulesByLine(postgresFindings(c, test.direct)))
		})
	}
}

// TestLintFS_ReportsADropADOBlockRuns pins what the parity rows above compare:
// a DROP TABLE a DO block runs is reported, and nothing calls the block
// unterminated.
func TestLintFS_ReportsADropADOBlockRuns(t *testing.T) {
	c := qt.New(t)
	c.Assert(rulesByLine(postgresFindings(c, "DO $$\nBEGIN\nDROP TABLE users;\nEND $$")), qt.DeepEquals, []string{
		"destructive/drop-table 3",
		"rollout/drop-table 3",
	})
}

// TestLintFS_SaysWhatOfADOBlockItDoesNotRead reports the text a block builds
// when it runs, and a body in another language, as not analyzed. The words a
// built statement spells are judged by the rules that guard data.
func TestLintFS_SaysWhatOfADOBlockItDoesNotRead(t *testing.T) {
	const builds = "this DO block runs SQL it builds when it runs, and the server runs it with the migration; " +
		"that part is not analyzed, so a clean result here says nothing about what it does"
	for _, test := range []struct {
		name, sql, message string
		want               []string
	}{
		{name: "a variable", sql: "DO $$ BEGIN\nEXECUTE statement; END $$;", message: builds,
			want: []string{"coverage/routine-body 1"}},
		{name: "a format that drops a table", sql: "DO $$ BEGIN\nEXECUTE format('DROP TABLE %I', name); END $$;", message: builds,
			want: []string{"coverage/routine-body 1", "destructive/drop-table 2"}},
		{name: "a joined name", sql: "DO $$ BEGIN\nEXECUTE 'DROP TABLE ' || name; END $$;", message: builds,
			want: []string{"coverage/routine-body 1", "destructive/drop-table 2"}},
		{name: "a built statement that takes nothing away", sql: "DO $$ BEGIN\nEXECUTE format('ALTER DATABASE %I SET search_path TO app', name); END $$;", message: builds,
			want: []string{"coverage/routine-body 1"}},
		{name: "another language", sql: "DO LANGUAGE plpython3u $$plpy.execute('DROP TABLE users')$$;",
			message: "this DO block is written in plpython3u, and the server runs it with the migration; " +
				"that part is not analyzed, so a clean result here says nothing about what it does",
			want: []string{"coverage/routine-body 1"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			findings := postgresFindings(c, test.sql)

			c.Assert(rulesByLine(findings), qt.DeepEquals, test.want)
			c.Assert(findings[0].Message, qt.Equals, test.message)
		})
	}
}

// TestLintFS_NamesATableABlockDrops names the table where the text spells it,
// and says where the block builds the name, with no table in the finding.
func TestLintFS_NamesATableABlockDrops(t *testing.T) {
	const loses = "DROP TABLE permanently deletes %s and every row in it; " +
		"take a verified backup first and consider a rename-and-retire window instead"
	subject := func(name string) []lint.Subject { return []lint.Subject{{Kind: lint.SubjectTable, Name: name}} }
	for _, test := range []struct {
		name, sql, table string
		subjects         []lint.Subject
	}{
		{name: "a joined name", sql: "DO $$ BEGIN EXECUTE 'DROP TABLE ' || quote_ident(r.tablename); END $$;",
			table: "a table whose name is built at run time"},
		{name: "a formatted name", sql: "DO $$ BEGIN EXECUTE format('DROP TABLE IF EXISTS %I.%I', s, t); END $$;",
			table: "a table whose name is built at run time"},
		{name: "a name of a schema that is built", sql: "DO $$ BEGIN EXECUTE format('DROP TABLE %I.users', s); END $$;",
			table: "table _.users", subjects: subject("_.users")},
		{name: "a table named by an underscore", sql: "DO $$ BEGIN DROP TABLE _; END $$;", table: "table _", subjects: subject("_")},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dropped := slices.DeleteFunc(postgresFindings(c, test.sql), func(finding lint.Finding) bool {
				return finding.Rule != "destructive/drop-table"
			})
			c.Assert(dropped, qt.HasLen, 1)
			c.Assert(dropped[0].Message, qt.Equals, fmt.Sprintf(loses, test.table))
			c.Assert(dropped[0].Context.Subjects, qt.DeepEquals, test.subjects)
		})
	}
}

// TestLintFS_ReportsNothingForADOBlockThatTakesNothingAway is the control: the
// words of a drop outside the statements the block runs, and statements that
// take nothing away.
func TestLintFS_ReportsNothingForADOBlockThatTakesNothingAway(t *testing.T) {
	for _, test := range []struct{ name, sql string }{
		{"a comment", "DO $$ BEGIN\n-- DROP TABLE users;\nNULL; END $$;"},
		{"a message", "DO $$ BEGIN RAISE NOTICE 'DROP TABLE users'; END $$;"},
		{"a variable's value", "DO $$ DECLARE s text := 'DROP TABLE users'; BEGIN PERFORM length(s); END $$;"},
		{"a string in a statement", "DO $$ BEGIN INSERT INTO log (text) VALUES ('DROP TABLE users'); END $$;"},
		{"a condition that names a drop", "DO $$ BEGIN IF 'DROP TABLE users' = 'x' THEN NULL; END IF; END $$;"},
		{"named rows", "DO $$ BEGIN DELETE FROM users WHERE id = 7; END $$;"},
		{"a role", "DO $$ BEGIN CREATE ROLE app; EXCEPTION WHEN duplicate_object THEN NULL; END $$;"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(postgresFindings(c, test.sql), qt.HasLen, 0)
		})
	}
}

// TestAnalyzeFS_NumbersTheStatementsAroundADOBlock keeps the index of each
// statement of the file: a finding on a statement of a block names the block,
// and neither a finding nor a change behind the block counts the statements in
// it. What a block changes is no change of the file's own statements.
func TestAnalyzeFS_NumbersTheStatementsAroundADOBlock(t *testing.T) {
	c := qt.New(t)
	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), routineFS(
		"DO $$ BEGIN DROP TABLE users; DROP TABLE audit.users; END $$;\nCREATE TABLE a (id int);\nDROP TABLE orders;\nDROP TABLE audit.orders;",
	), lint.Options{DirFormat: migrationfile.DirFormatAtlas, Dialect: "postgres", SchemaScope: "public"})
	c.Assert(err, qt.IsNil)
	reported := make([]string, 0)
	for _, finding := range analysis.Findings() {
		reported = append(reported, finding.Rule+" "+strconv.Itoa(finding.Context.StatementIndex))
	}
	changed := make([]int, 0)
	for _, change := range analysis.Files()[0].Changes {
		changed = append(changed, change.StatementIndex)
	}

	c.Assert(reported, qt.DeepEquals, []string{
		"destructive/drop-table 0", "rollout/drop-table 0", "destructive/drop-table 2", "rollout/drop-table 2",
	})
	c.Assert(changed, qt.DeepEquals, []int{1, 2})
}

// TestLintFS_ADOBlockClearsNoLaterFinding: a block may skip the CREATE it
// holds, so a later drop of the same table is still a drop of a table the
// migration found.
func TestLintFS_ADOBlockClearsNoLaterFinding(t *testing.T) {
	for _, test := range []struct{ name, sql string }{
		{"a drop after the block", "DO $$ BEGIN IF a THEN CREATE TABLE users (id int); END IF; END $$;\nDROP TABLE users;"},
		{"a drop in the block", "DO $$ BEGIN IF a THEN CREATE TABLE users (id int); END IF;\nDROP TABLE users; END $$;"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(rulesByLine(postgresFindings(c, test.sql)), qt.DeepEquals, []string{"destructive/drop-table 2", "rollout/drop-table 2"})
		})
	}
}

// TestLintFS_ADirectiveCoversTheStatementsOfADOBlock: a directive above the
// block covers every statement in it, and one inside covers the next statement.
func TestLintFS_ADirectiveCoversTheStatementsOfADOBlock(t *testing.T) {
	for _, test := range []struct {
		name, sql string
		want      []string
	}{
		{"above the block", "-- ptah:nolint destructive/drop-table, rollout/drop-table\nDO $$ BEGIN\nDROP TABLE a;\nDROP TABLE b; END $$;", make([]string, 0)},
		{"inside the block", "DO $$ BEGIN\n-- ptah:nolint destructive/drop-table, rollout/drop-table\nDROP TABLE a;\nDROP TABLE b; END $$;",
			[]string{"destructive/drop-table 4", "rollout/drop-table 4"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(rulesByLine(postgresFindings(c, test.sql)), qt.DeepEquals, test.want)
		})
	}
}
