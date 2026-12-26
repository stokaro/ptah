package safety_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/migration/safety"
)

// TestAssessSQL_RatesNoRemovalSafe rates one statement of each form that takes
// data, an object or a protection away, as an operator may write it into a plan
// under review. None of them is shown as safe.
func TestAssessSQL_RatesNoRemovalSafe(t *testing.T) {
	for _, test := range []struct{ dialect, statement string }{
		{"postgres", "DO $$ BEGIN DROP TABLE users; END $$"},
		{"postgres", "DO $$ BEGIN EXECUTE 'TRUNCATE users'; END $$"},
		{"postgres", "DROP OWNED BY app CASCADE"},
		{"postgres", "DROP FOREIGN TABLE remote_users"},
		{"postgres", "ALTER FOREIGN TABLE remote_users DROP COLUMN email"},
		{"postgres", "ALTER FOREIGN TABLE IF EXISTS remote_users ADD note text, DROP email"},
		{"postgres", "ALTER FOREIGN TABLE remote_users DROP CONSTRAINT positive"},
		{"postgres", "ALTER FOREIGN TABLE remote_users ALTER COLUMN email DROP NOT NULL"},
		{"postgres", "DROP SERVER s CASCADE"},
		{"postgres", "DROP DOMAIN d CASCADE"},
		{"postgres", "DROP ROUTINE r()"},
		{"postgres", "ALTER TYPE address DROP ATTRIBUTE zip"},
		{"mysql", "ALTER TABLE t DROP PARTITION p0"},
		{"mysql", "ALTER TABLE t TRUNCATE PARTITION ALL"},
		{"mysql", "DROP TABLES a, b"},
		{"mysql", "ALTER TABLE t DROP CHECK ck"},
		{"mysql", "DROP EVENT e"},
		{"oracle", "BEGIN EXECUTE IMMEDIATE 'DROP TABLE x'; END;"},
		{"oracle", "DROP USER u CASCADE"},
		{"oracle", "ALTER TABLE t SET UNUSED (c)"},
		{"clickhouse", "ALTER TABLE t DROP PARTITION 'x'"},
		{"clickhouse", "ALTER TABLE t DELETE WHERE 1"},
		{"clickhouse", "DETACH TABLE t PERMANENTLY"},
	} {
		t.Run(test.dialect+"/"+test.statement, func(t *testing.T) {
			c := qt.New(t)

			got, err := safety.AssessSQL(c.Context(), builtintest.Runtime(), test.dialect, []string{test.statement})

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.HasLen, 1)
			c.Check(got[0].Severity, qt.Equals, safety.Destructive)
			c.Check(got[0].Reason, qt.Not(qt.Equals), safeReason)
		})
	}
}

// TestAssessSQL_SaysThatAnEffectIsUnknown rates a statement whose text does not
// show what the server runs: it is not safe, and the reason says that the
// effect is unknown. It is a warning and not destructive, since most calls in a
// migration remove nothing.
func TestAssessSQL_SaysThatAnEffectIsUnknown(t *testing.T) {
	const unknown = "the effect of the statement is unknown: it "
	const (
		procedure = unknown + "calls a procedure, whose body is not read"
		prepared  = unknown + "runs a procedure or a prepared statement, whose text is not read"
		dynamic   = unknown + "runs SQL it builds when it runs"
		function  = unknown + "calls a function, whose body is not read"
	)
	for _, test := range []struct{ name, dialect, statement, reason string }{
		{"CALL on PostgreSQL", "postgres", "CALL p()", procedure},
		{"CALL on MySQL", "mysql", "CALL app.p(1, 'a')", procedure},
		{"EXECUTE of a prepared statement", "postgres", "EXECUTE p(1)", prepared},
		{"EXECUTE of a prepared statement on MySQL", "mysql", "EXECUTE x USING @a", prepared},
		{"EXEC of a procedure", "sqlserver", "EXEC dbo.p @id = 1", prepared},
		{"EXEC of a procedure whose result is kept", "sqlserver", "EXEC @code = dbo.p", prepared},
		{"EXEC of a variable", "sqlserver", "EXEC(@sql)", dynamic},
		{"sp_executesql of a variable", "sqlserver", "EXEC sp_executesql @sql", dynamic},
		{"an anonymous block with computed SQL", "oracle", "DECLARE s VARCHAR2(99) := f(1); BEGIN EXECUTE IMMEDIATE s; END;", dynamic},
		{"a DO block with computed SQL", "postgres", "DO $$ DECLARE s text; BEGIN SELECT string_agg(x, ';') INTO s FROM q; EXECUTE s; END $$", dynamic},
		{"a DO block that calls a function", "postgres", "DO $$ BEGIN PERFORM purge(); END $$", function},
		{"a DO block that calls a procedure", "postgres", "DO $$ BEGIN CALL purge(); END $$", procedure},
		{"a block that calls a procedure", "mariadb", "BEGIN NOT ATOMIC CALL purge(); END", procedure},
		{"EXECUTE IMMEDIATE of a variable", "mariadb", "EXECUTE IMMEDIATE @sql", dynamic},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := safety.AssessSQL(c.Context(), builtintest.Runtime(), test.dialect, []string{test.statement})

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.HasLen, 1)
			c.Check(got[0].Severity, qt.Equals, safety.Warning)
			c.Check(got[0].Reason, qt.Equals, test.reason)
		})
	}
}

// TestAssessSQL_KeepsAReadStatementSafe is the control: the text of each
// statement shows everything it does.
func TestAssessSQL_KeepsAReadStatementSafe(t *testing.T) {
	for _, test := range []struct{ name, dialect, statement string }{
		{"a DO block of plain statements", "postgres", "DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_type WHERE typname = 'mood') THEN CREATE TYPE mood AS ENUM ('a'); END IF; END $$"},
		{"a DO block that asks the catalog", "postgres", "DO $$ BEGIN IF to_regclass('public.t') IS NULL THEN CREATE TABLE t (a int); END IF; END $$"},
		{"a grant of EXECUTE", "postgres", "GRANT EXECUTE ON FUNCTION f() TO app"},
		{"a property set by a system procedure", "sqlserver", "EXEC sp_addextendedproperty @name = N'MS_Description', @value = N'x'"},
		{"sp_executesql of a literal", "sqlserver", "EXEC sp_executesql N'CREATE TABLE dbo.t (a int)'"},
		{"a prepared SELECT", "postgres", "PREPARE p AS SELECT 1"},
		{"a column added to a foreign table", "postgres", "ALTER FOREIGN TABLE remote_users ADD COLUMN email text"},
		{"a column named call", "postgres", "ALTER TABLE t ADD COLUMN call int"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := safety.AssessSQL(c.Context(), builtintest.Runtime(), test.dialect, []string{test.statement})

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.HasLen, 1)
			c.Check(got[0].Severity, qt.Equals, safety.Safe)
			c.Check(got[0].Reason, qt.Equals, safeReason)
		})
	}
}
