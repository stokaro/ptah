package sqllint

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/internal/builtintest"
)

func TestLintSource_TableWithoutPrimaryKey(t *testing.T) {
	c := qt.New(t)

	findings, err := LintSource(t.Context(), Source{
		Name: "schema.sql",
		SQL:  "CREATE TABLE users (email TEXT NOT NULL);",
	}, Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: platform.Postgres})

	c.Assert(err, qt.IsNil)
	c.Assert(findings, qt.HasLen, 1)
	c.Assert(findings[0].Rule, qt.Equals, RuleTableWithoutPrimaryKey)
	c.Assert(findings[0].Severity, qt.Equals, SeverityWarning)
	c.Assert(findings[0].File, qt.Equals, "schema.sql")
}

func TestLintSource_TablePrimaryKeyPasses(t *testing.T) {
	c := qt.New(t)

	findings, err := LintSource(t.Context(), Source{
		Name: "schema.sql",
		SQL:  "CREATE TABLE users (id BIGINT PRIMARY KEY, email TEXT NOT NULL);",
	}, Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: platform.Postgres})

	c.Assert(err, qt.IsNil)
	c.Assert(findings, qt.HasLen, 0)
}

func TestLintSource_DisabledRules(t *testing.T) {
	c := qt.New(t)

	findings, err := LintSource(t.Context(), Source{
		Name: "schema.sql",
		SQL:  "CREATE TABLE users (email TEXT NOT NULL);",
	}, Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(),
		Dialect:       platform.Postgres,
		DisabledRules: []string{RuleTableWithoutPrimaryKey},
	})

	c.Assert(err, qt.IsNil)
	c.Assert(findings, qt.HasLen, 0)
}

func TestLintSource_UnsupportedStatementIsExplicit(t *testing.T) {
	c := qt.New(t)

	findings, err := LintSource(t.Context(), Source{
		Name: "query.sql",
		SQL:  "SELECT 1;",
	}, Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: platform.Postgres})

	c.Assert(err, qt.IsNil)
	c.Assert(findings, qt.HasLen, 1)
	c.Assert(findings[0].Rule, qt.Equals, RuleUnsupportedStatement)
	c.Assert(findings[0].Severity, qt.Equals, SeverityError)
	c.Assert(findings[0].Message, qt.Contains, "SELECT")
}

func TestLintSource_UnsupportedStatementLocationSkipsLeadingComments(t *testing.T) {
	c := qt.New(t)

	findings, err := LintSource(t.Context(), Source{
		Name: "query.sql",
		SQL:  "-- heading comment\nSELECT 1;",
	}, Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: platform.Postgres})

	c.Assert(err, qt.IsNil)
	c.Assert(findings, qt.HasLen, 1)
	c.Assert(findings[0].Rule, qt.Equals, RuleUnsupportedStatement)
	c.Assert(findings[0].Line, qt.Equals, 2)
	c.Assert(findings[0].Column, qt.Equals, 1)
}

func TestLintSource_UnsupportedParserErrorIsExplicit(t *testing.T) {
	c := qt.New(t)

	// The unsupported-statement path needs a statement the grammar has no
	// rule for, and a subscription is one: it connects to another server, so
	// no desired schema declares it.
	findings, err := LintSource(t.Context(), Source{
		Name: "subscription.sql",
		SQL:  "CREATE SUBSCRIPTION s CONNECTION 'host=elsewhere' PUBLICATION p;",
	}, Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: platform.Postgres})

	c.Assert(err, qt.IsNil)
	c.Assert(findings, qt.HasLen, 1)
	c.Assert(findings[0].Rule, qt.Equals, RuleUnsupportedStatement)
	c.Assert(findings[0].Severity, qt.Equals, SeverityError)
	c.Assert(findings[0].Title, qt.Equals, "Unsupported SQL statement")
}

// TestLintSource_CreatePolicyIsSupported holds what "supported" means here: the
// parser models the statement and the run succeeds.
//
// It asserted zero findings, and now asserts nothing above info. The difference
// is coverage/unanalyzed-statements, which says no rule examined the statement -- true of CREATE POLICY,
// and the point of reporting it. Only SeverityError decides the exit code
// (internal/cli/sql/sql.go), so the run still succeeds and the claim this test was
// written to make is unchanged (stokaro/ptah#1270).
func TestLintSource_CreatePolicyIsSupported(t *testing.T) {
	c := qt.New(t)

	findings, err := LintSource(t.Context(), Source{
		Name: "policy.sql",
		SQL:  "CREATE POLICY p ON users USING (true);",
	}, Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: platform.Postgres})

	c.Assert(err, qt.IsNil)
	for _, finding := range findings {
		c.Assert(finding.Severity, qt.Equals, SeverityInfo,
			qt.Commentf("a supported statement must not report above info: %#v", finding))
	}
}

func TestLintSource_RawSQLNodesAreExplicitUnsupportedFindings(t *testing.T) {
	tests := []struct {
		name string
		sql  string
	}{
		{
			name: "create function",
			sql:  "CREATE FUNCTION f() RETURNS void AS $$ BEGIN RAISE NOTICE 'x'; END $$ LANGUAGE plpgsql;",
		},
		{
			name: "create procedure",
			sql:  "CREATE PROCEDURE p() LANGUAGE SQL AS $$ SELECT 1 $$;",
		},
		{
			name: "create trigger execute function",
			sql:  "CREATE TRIGGER trg AFTER INSERT ON users FOR EACH ROW EXECUTE FUNCTION audit_user();",
		},
		{
			name: "do block",
			sql:  "DO $$ BEGIN RAISE NOTICE 'x'; END $$;",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			findings, err := LintSource(t.Context(), Source{
				Name: "raw.sql",
				SQL:  tt.sql,
			}, Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: platform.Postgres})

			c.Assert(err, qt.IsNil)
			c.Assert(findings, qt.HasLen, 1)
			c.Assert(findings[0].Rule, qt.Equals, RuleUnsupportedStatement)
			c.Assert(findings[0].Severity, qt.Equals, SeverityError)
			c.Assert(findings[0].Line, qt.Equals, 1)
			c.Assert(findings[0].Column, qt.Equals, 1)
		})
	}
}

func TestLintSource_MySQLRoutineNodesAreExplicitUnsupportedFindings(t *testing.T) {
	c := qt.New(t)

	for _, dialect := range []string{platform.MySQL, platform.MariaDB} {
		findings, err := LintSource(t.Context(), Source{
			Name: "routine.sql",
			SQL: `DELIMITER //
CREATE PROCEDURE p1()
BEGIN
  SELECT 1;
END//
DELIMITER ;`,
		}, Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: dialect})

		c.Assert(err, qt.IsNil)
		c.Assert(findings, qt.HasLen, 1)
		c.Assert(findings[0].Rule, qt.Equals, RuleUnsupportedStatement)
		c.Assert(findings[0].Severity, qt.Equals, SeverityError)
		c.Assert(findings[0].Message, qt.Contains, "CREATE PROCEDURE")
	}
}

func TestLintSource_SQLServerRoutineNodesAreExplicitUnsupportedFindings(t *testing.T) {
	c := qt.New(t)

	findings, err := LintSource(t.Context(), Source{
		Name: "routine.sql",
		SQL: `CREATE PROCEDURE [dbo].[p1] AS
BEGIN
  SELECT 1;
END`,
	}, Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: platform.SQLServer})

	c.Assert(err, qt.IsNil)
	c.Assert(findings, qt.HasLen, 1)
	c.Assert(findings[0].Rule, qt.Equals, RuleUnsupportedStatement)
	c.Assert(findings[0].Severity, qt.Equals, SeverityError)
	c.Assert(findings[0].Message, qt.Contains, "CREATE PROCEDURE")
}

// A procedure whose body creates a table after a block is one statement, not a
// body whose end cannot be told.
func TestLintSource_SQLServerProcedureCreatingATableParses(t *testing.T) {
	c := qt.New(t)

	findings, err := LintSource(t.Context(), Source{
		Name: "proc.sql",
		SQL: `CREATE PROCEDURE [dbo].[init] AS
IF 1 = 1 BEGIN SELECT 1 END
CREATE TABLE staging (id int PRIMARY KEY);
GO`,
	}, Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: platform.SQLServer})

	c.Assert(err, qt.IsNil)
	c.Assert(findings, qt.HasLen, 1)
	c.Assert(findings[0].Rule, qt.Equals, RuleUnsupportedStatement)
	c.Assert(findings[0].Message, qt.Contains, "CREATE PROCEDURE")
}

func TestLintSource_UnsupportedStatementDoesNotMaskLaterDDL(t *testing.T) {
	c := qt.New(t)

	findings, err := LintSource(t.Context(), Source{
		Name: "mixed.sql",
		SQL: `CREATE SUBSCRIPTION s CONNECTION 'host=elsewhere' PUBLICATION p;
CREATE TABLE audit_log (message TEXT NOT NULL);`,
	}, Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: platform.Postgres})

	c.Assert(err, qt.IsNil)
	c.Assert(findings, qt.HasLen, 2)
	c.Assert(findings[0].Rule, qt.Equals, RuleUnsupportedStatement)
	c.Assert(findings[1].Rule, qt.Equals, RuleTableWithoutPrimaryKey)
	c.Assert(findings[1].Line, qt.Equals, 2)
}

func TestLintSource_SQLServerProcedureWithoutBeginStaysSingleStatement(t *testing.T) {
	c := qt.New(t)

	findings, err := LintSource(t.Context(), Source{
		Name: "proc.sql",
		SQL: `CREATE PROCEDURE [dbo].[list_users] AS
SELECT 1 AS [first];
SELECT 2 AS [second];
GO /* deploy */
CREATE TABLE after_proc (id int);`,
	}, Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: platform.SQLServer})

	c.Assert(err, qt.IsNil)
	c.Assert(findings, qt.HasLen, 2)
	c.Assert(findings[0].Rule, qt.Equals, RuleUnsupportedStatement)
	c.Assert(findings[0].Message, qt.Contains, "CREATE PROCEDURE")
	c.Assert(findings[1].Rule, qt.Equals, RuleTableWithoutPrimaryKey)
	c.Assert(findings[1].Message, qt.Contains, "after_proc")
}

func TestLintSource_CapabilityAwareCreateIndexConcurrently(t *testing.T) {
	c := qt.New(t)
	source := Source{
		Name: "index.sql",
		SQL:  "CREATE INDEX CONCURRENTLY idx_users_email ON users (email);",
	}

	postgresFindings, err := LintSource(t.Context(), source, Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(),
		Dialect:      platform.Postgres,
		Capabilities: capability.Postgres16(),
	})
	c.Assert(err, qt.IsNil)
	c.Assert(postgresFindings, qt.HasLen, 0)

	cockroachFindings, err := LintSource(t.Context(), source, Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(),
		Dialect:      platform.CockroachDB,
		Capabilities: capability.CockroachDB23(),
	})
	c.Assert(err, qt.IsNil)
	c.Assert(cockroachFindings, qt.HasLen, 1)
	c.Assert(cockroachFindings[0].Rule, qt.Equals, RuleUnsupportedCapability)
	c.Assert(cockroachFindings[0].Severity, qt.Equals, SeverityError)
}

// TestLintSource_PartitionHasNoKeyOfItsOwn reads a partition as the table it is: its
// keys are copies of its parent's, so no statement can say it lacks one. The ordinary
// table beside it is the control.
func TestLintSource_PartitionHasNoKeyOfItsOwn(t *testing.T) {
	c := qt.New(t)

	findings, err := LintSource(t.Context(), Source{Name: "schema.sql", SQL: `
CREATE TABLE plain (id int);
CREATE TABLE e1 PARTITION OF events FOR VALUES FROM (1) TO (10);
`}, Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: platform.Postgres})

	c.Assert(err, qt.IsNil)
	c.Assert(findings, qt.HasLen, 1)
	c.Assert(findings[0].Rule, qt.Equals, RuleTableWithoutPrimaryKey)
	c.Assert(findings[0].Message, qt.Equals, `table "plain" has no primary key`)
}
