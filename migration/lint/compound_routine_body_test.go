package lint_test

import (
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/migration/lint"
	"ptah.run/migration/migrationfile"
)

// TestAnalyzeFS_ACompoundRoutineBodyIsOneStatement pins the first half of
// stokaro/ptah#2069.
//
// A routine whose body carries its own statement terminators was cut at the
// first one. Neither fragment parsed -- `CREATE PROCEDURE p() BEGIN SELECT 1`
// is not a statement and neither is `END` -- so the routine contributed no
// change at all, while the same routine written with a single-statement body
// contributed one. A migration that creates a procedure reported nothing
// created.
func TestAnalyzeFS_ACompoundRoutineBodyIsOneStatement(t *testing.T) {
	rows := []struct {
		name    string
		dialect string
		sql     string
		object  string
	}{
		{
			name:    "mysql procedure",
			dialect: "mysql",
			sql:     "CREATE PROCEDURE purge()\nBEGIN\n  DELETE FROM audit;\n  DELETE FROM sessions;\nEND;\n",
			object:  "purge",
		},
		{
			name:    "mysql function with a declaration",
			dialect: "mysql",
			sql:     "CREATE FUNCTION total() RETURNS INT DETERMINISTIC\nBEGIN\n  DECLARE n INT;\n  SET n = 1;\n  RETURN n;\nEND;\n",
			object:  "total",
		},
		{
			name:    "sqlserver procedure with an AS body",
			dialect: "sqlserver",
			sql:     "CREATE PROCEDURE purge AS\nBEGIN\n  DELETE FROM audit;\n  DELETE FROM sessions;\nEND;\n",
			object:  "purge",
		},
		{
			name:    "sqlserver procedure stores the rest of its emitted piece",
			dialect: "sqlserver",
			sql:     "CREATE PROCEDURE purge AS\nBEGIN\n  SELECT 1;\nEND\nDROP TABLE users;\n",
			object:  "purge",
		},
		{
			name:    "postgres dollar-quoted body, which was never cut",
			dialect: "postgres",
			sql:     "CREATE FUNCTION total() RETURNS int AS $$\nBEGIN\n  PERFORM 1;\n  RETURN 1;\nEND;\n$$ LANGUAGE plpgsql;\n",
			object:  "total",
		},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), routineFS(row.sql), lint.Options{
				DirFormat: migrationfile.DirFormatAtlas,
				Dialect:   row.dialect,
			})

			c.Assert(err, qt.IsNil)
			file := analysis.Files()[0]
			c.Assert(file.Statements, qt.HasLen, 1,
				qt.Commentf("statements: %#v", file.Statements))
			c.Assert(changeObjects(file.Changes), qt.DeepEquals, []string{row.object})
		})
	}
}

func TestAnalyzeFS_TSQLDropAfterProcedurePiece(t *testing.T) {
	c := qt.New(t)
	const sql = "CREATE PROCEDURE purge AS\nBEGIN\n  SELECT 1;\nEND;\nDROP TABLE users;\n"
	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), routineFS(sql), lint.Options{
		DirFormat: migrationfile.DirFormatAtlas,
		Dialect:   "sqlserver",
	})
	c.Assert(err, qt.IsNil)
	file := analysis.Files()[0]
	c.Assert(file.Statements, qt.HasLen, 2)
	c.Assert(changeObjects(file.Changes), qt.DeepEquals, []string{"purge", "users"})
}

// TestAnalyzeFS_ARoutineBodyIsNotAMigrationStatement pins the second half, and
// it is the half that reported something untrue rather than nothing.
//
// Cutting the body left every statement after the first standing alone, where
// the rules read it as a step the migration performs. A DROP TABLE inside a
// procedure body -- which runs when somebody calls the procedure, and never at
// migration time -- was reported as a destructive migration.
func TestAnalyzeFS_ARoutineBodyIsNotAMigrationStatement(t *testing.T) {
	rows := []struct {
		name     string
		sql      string
		wantRule []string
	}{
		{
			// coverage/routine-body says the body was not read; no DS rule says it was
			// destructive, which is the claim this test holds
			// (stokaro/ptah#1270).
			name:     "a drop inside a routine body",
			sql:      "CREATE PROCEDURE purge()\nBEGIN\n  DELETE FROM audit;\n  DROP TABLE users;\nEND;\n",
			wantRule: []string{"coverage/routine-body"},
		},
		{
			name:     "a drop the migration really performs, after the routine",
			sql:      "CREATE PROCEDURE purge()\nBEGIN\n  DELETE FROM audit;\n  DROP TABLE sessions;\nEND;\n\nDROP TABLE users;\n",
			wantRule: []string{"coverage/routine-body", "destructive/drop-table", "rollout/drop-table"},
		},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), routineFS(row.sql), lint.Options{
				DirFormat: migrationfile.DirFormatAtlas,
				Dialect:   "mysql",
			})

			c.Assert(err, qt.IsNil)
			c.Assert(findingRules(analysis.Findings()), qt.DeepEquals, row.wantRule)
		})
	}
}

// routineFS is one up migration holding the given SQL.
func routineFS(sql string) fstest.MapFS {
	return fstest.MapFS{"1_routine.sql": &fstest.MapFile{Data: []byte(sql)}}
}

// changeObjects lists the objects a file's changes name.
func changeObjects(changes []lint.SchemaChange) []string {
	objects := make([]string, 0, len(changes))
	for _, change := range changes {
		objects = append(objects, change.Object)
	}
	return objects
}

// findingRules lists the rules a run reported, nil when it reported none.
func findingRules(findings []lint.Finding) []string {
	if len(findings) == 0 {
		return nil
	}
	rules := make([]string, 0, len(findings))
	for _, finding := range findings {
		rules = append(rules, finding.Rule)
	}
	return rules
}

// TestAnalyzeFS_DS106ReadsTheStatementAndNotTheBody pins the anchor.
//
// destructive/remove-enum-value was the one built-in scan with no statement anchor: it walked every
// word a statement carried, and a routine body is words. Creating a function
// whose body deletes from pg_enum was reported as an enum-value removal, at
// error severity, in the one family the apply gate refuses on -- while the
// `$$`-quoted spelling of the same body reported nothing, because a
// dollar-quoted body is one token. The rule's answer depended on how the author
// quoted a body it had no business reading (stokaro/ptah#2358).
func TestAnalyzeFS_DS106ReadsTheStatementAndNotTheBody(t *testing.T) {
	rows := []struct {
		name     string
		sql      string
		wantRule []string
	}{
		{
			// The row the issue is about: tokenized body, unanchored scan.
			name: "a pg_enum delete inside a BEGIN ATOMIC body",
			sql:  "CREATE FUNCTION f() RETURNS void LANGUAGE SQL\nBEGIN ATOMIC DELETE FROM pg_enum; END;\n",
			// coverage/routine-body says the body was not read; destructive/remove-enum-value must not say it removed
			// an enum value.
			wantRule: []string{"coverage/routine-body"},
		},
		{
			// The same body the parser hands over as one token. It reported
			// nothing before and must still report nothing, so that the fix is
			// an agreement between the two spellings rather than a new
			// disagreement.
			name:     "the same body dollar-quoted",
			sql:      "CREATE FUNCTION f() RETURNS void LANGUAGE plpgsql AS $$ BEGIN DELETE FROM pg_enum; END; $$;\n",
			wantRule: []string{"coverage/routine-body"},
		},
		{
			// The control that keeps the anchor from being a blanket silence.
			name:     "a pg_enum delete the migration really performs",
			sql:      "DELETE FROM pg_enum WHERE enumlabel = 'legacy';\n",
			wantRule: []string{"destructive/remove-enum-value"},
		},
		{
			// The second form, which belongs to ALTER TYPE and is read there.
			name:     "an enum value dropped by ALTER TYPE",
			sql:      "ALTER TYPE mood DROP VALUE 'legacy';\n",
			wantRule: []string{"destructive/remove-enum-value"},
		},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), routineFS(row.sql), lint.Options{
				DirFormat: migrationfile.DirFormatAtlas,
				Dialect:   "postgres",
			})

			c.Assert(err, qt.IsNil)
			c.Assert(findingRules(analysis.Findings()), qt.DeepEquals, row.wantRule)
		})
	}
}

// TestAnalyzeFS_DS107CoversEveryObjectItClaims pins the keyword list against
// the summary the reference page publishes.
//
// Dropping a procedure or a trigger removes behavior a caller depends on
// exactly as dropping a function does, and destructive/drop-object is the family that decides
// whether an apply proceeds. Both went unreported (stokaro/ptah#2358).
//
// Every keyword the rule claims has a row, so widening the list cannot silently
// drop one of the six it already covered.
func TestAnalyzeFS_DS107CoversEveryObjectItClaims(t *testing.T) {
	rows := []struct {
		name     string
		sql      string
		wantRule []string
	}{
		{name: "procedure", sql: "DROP PROCEDURE p();\n", wantRule: []string{"destructive/drop-object"}},
		{name: "trigger", sql: "DROP TRIGGER t ON users;\n", wantRule: []string{"destructive/drop-object"}},
		{name: "function", sql: "DROP FUNCTION f();\n", wantRule: []string{"destructive/drop-object"}},
		{name: "type", sql: "DROP TYPE mood;\n", wantRule: []string{"destructive/drop-object"}},
		{name: "extension", sql: "DROP EXTENSION hstore;\n", wantRule: []string{"destructive/drop-object"}},
		{name: "role", sql: "DROP ROLE reporting;\n", wantRule: []string{"destructive/drop-object"}},
		{name: "policy", sql: "DROP POLICY p ON users;\n", wantRule: []string{"destructive/drop-object"}},
		{name: "schema", sql: "DROP SCHEMA staging;\n", wantRule: []string{"destructive/drop-object"}},
		{name: "view", sql: "DROP VIEW v;\n", wantRule: []string{"destructive/drop-object"}},
		{name: "view the file creates again", sql: "DROP VIEW v;\nCREATE VIEW v AS SELECT 1 AS n;\n", wantRule: nil},
		{name: "view the file creates again after CASCADE", sql: "DROP VIEW v CASCADE;\nCREATE VIEW v AS SELECT 1 AS n;\n",
			wantRule: []string{"destructive/drop-object"}},
		{name: "another view created after the drop", sql: "DROP VIEW v;\nCREATE VIEW w AS SELECT 1 AS n;\n",
			wantRule: []string{"destructive/drop-object"}},
		{name: "materialized view the file creates again", sql: "DROP MATERIALIZED VIEW v;\nCREATE MATERIALIZED VIEW v AS SELECT 1 AS n;\n",
			wantRule: []string{"destructive/drop-object"}},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), routineFS(row.sql), lint.Options{
				DirFormat: migrationfile.DirFormatAtlas,
				Dialect:   "postgres",
			})

			c.Assert(err, qt.IsNil)
			c.Assert(findingRules(analysis.Findings()), qt.DeepEquals, row.wantRule)
		})
	}
}

// TestAnalyzeFS_DS107CoversSQLServerStorage pins the SQL Server storage
// removals the rule reports: a partition function or scheme dropped, and a
// file or a filegroup taken out of the database. Adding one is not reported.
func TestAnalyzeFS_DS107CoversSQLServerStorage(t *testing.T) {
	rows := []struct {
		name     string
		sql      string
		wantRule []string
	}{
		{name: "partition function", sql: "DROP PARTITION FUNCTION [pf];\n", wantRule: []string{"destructive/drop-object"}},
		{name: "partition scheme", sql: "DROP PARTITION SCHEME [ps];\n", wantRule: []string{"destructive/drop-object"}},
		{name: "file", sql: "ALTER DATABASE CURRENT REMOVE FILE [fg_1];\n", wantRule: []string{"destructive/drop-object"}},
		{name: "filegroup", sql: "ALTER DATABASE CURRENT REMOVE FILEGROUP [fg];\n", wantRule: []string{"destructive/drop-object"}},
		{name: "named database", sql: "ALTER DATABASE [app] REMOVE FILEGROUP [fg];\n", wantRule: []string{"destructive/drop-object"}},
		{name: "filegroup added", sql: "ALTER DATABASE CURRENT ADD FILEGROUP [fg];\n", wantRule: nil},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), routineFS(row.sql), lint.Options{
				DirFormat: migrationfile.DirFormatAtlas,
				Dialect:   "sqlserver",
			})

			c.Assert(err, qt.IsNil)
			c.Assert(findingRules(analysis.Findings()), qt.DeepEquals, row.wantRule)
		})
	}
}

// TestAnalyzeFS_ARoutineWhoseBodyIsNotReadIsNotCleanEither pins the other half
// of the principle above.
//
// The rules correctly say nothing about what a routine body does -- it runs
// when somebody calls the routine, never at migration time. But silence about
// the body and silence about the whole file are different facts, and until
// coverage/routine-body the operator could not tell them apart: a migration whose only
// statement was a function dropping a table inside its body reported no
// findings and exit 0, which reads as "checked and safe" rather than "not
// checked" (stokaro/ptah#1270).
func TestAnalyzeFS_ARoutineWhoseBodyIsNotReadIsNotCleanEither(t *testing.T) {
	rows := []struct {
		name     string
		sql      string
		dialect  string
		wantRule []string
	}{
		{
			// The row the criterion is about.
			name: "a function whose body drops a table",
			sql: "CREATE FUNCTION f() RETURNS void AS $$\nBEGIN\n" +
				"  DROP TABLE legacy_audit;\nEND;\n$$ LANGUAGE plpgsql;\n",
			dialect: "postgres", wantRule: []string{"coverage/routine-body"},
		},
		{
			name:    "a compound procedure body",
			sql:     "CREATE PROCEDURE p()\nBEGIN\n  DROP TABLE legacy_audit;\nEND;\n",
			dialect: "mysql", wantRule: []string{"coverage/routine-body"},
		},
		{
			name:    "a replaced routine is still a routine",
			sql:     "CREATE OR REPLACE FUNCTION f() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$;\n",
			dialect: "postgres", wantRule: []string{"coverage/routine-body"},
		},
		{
			// The control that keeps coverage/routine-body from swallowing the real finding:
			// a DROP the migration performs is still reported, at error.
			name:    "the same drop the migration really performs",
			sql:     "DROP TABLE legacy_audit;\n",
			dialect: "postgres", wantRule: []string{"destructive/drop-table", "rollout/drop-table"},
		},
		{
			// The control that keeps it from firing on everything.
			name:    "a migration with no routine",
			sql:     "CREATE TABLE users (id BIGINT PRIMARY KEY);\n",
			dialect: "postgres", wantRule: nil,
		},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), routineFS(row.sql), lint.Options{
				DirFormat: migrationfile.DirFormatAtlas,
				Dialect:   row.dialect,
			})

			c.Assert(err, qt.IsNil)
			c.Assert(findingRules(analysis.Findings()), qt.DeepEquals, row.wantRule)
		})
	}
}

// TestAnalyzeFS_TheRoutineCoverageFindingDoesNotBlock pins the severity.
//
// Nothing is wrong with a migration that defines a routine. What is incomplete
// is the analysis, and a finding that refused an apply for that would be a
// worse answer than the silence it replaces.
func TestAnalyzeFS_TheRoutineCoverageFindingDoesNotBlock(t *testing.T) {
	c := qt.New(t)

	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), routineFS(
		"CREATE FUNCTION f() RETURNS void AS $$ BEGIN DROP TABLE t; END; $$ LANGUAGE plpgsql;\n",
	), lint.Options{DirFormat: migrationfile.DirFormatAtlas, Dialect: "postgres"})

	c.Assert(err, qt.IsNil)
	findings := analysis.Findings()
	c.Assert(findings, qt.HasLen, 1)
	c.Assert(findings[0].Severity, qt.Equals, lint.SeverityInfo)
}
