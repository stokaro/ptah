package safety_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/migration/safety"
)

func TestEngineChangeStatements(t *testing.T) {
	const dict = "DICTIONARY labels (id UInt64, label String) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'items')) LIFETIME(60) LAYOUT(FLAT())"
	for _, tc := range []struct {
		dialect, statement, subject string
		severity                    safety.Severity
	}{
		{"sqlserver", "CREATE TYPE [dbo].[email] FROM nvarchar(320) NULL", "email", safety.Safe},
		{"sqlserver", "DROP TYPE [dbo].[email]", "email", safety.Destructive},
		{"sqlserver", "CREATE FULLTEXT CATALOG [search]", "search", safety.Safe},
		{"sqlserver", "DROP FULLTEXT CATALOG [search]", "search", safety.Destructive},
		{"sqlserver", "CREATE FULLTEXT INDEX ON [dbo].[docs] ([title]) KEY INDEX [pk_docs] ON [search]", "docs", safety.Warning},
		{"sqlserver", "DROP FULLTEXT INDEX ON [dbo].[docs]", "docs", safety.Warning},
		{"clickhouse", "CREATE " + dict, "labels", safety.Safe},
		{"clickhouse", "DROP DICTIONARY labels", "labels", safety.Destructive},
		{"clickhouse", "CREATE OR REPLACE " + dict, "labels", safety.Warning},
		{"clickhouse", "ALTER TABLE events ADD PROJECTION p (SELECT id ORDER BY id)", "events", safety.Warning},
		{"clickhouse", "ALTER TABLE events MATERIALIZE PROJECTION p", "events", safety.Warning},
		{"clickhouse", "ALTER TABLE events DROP PROJECTION p", "events", safety.Warning},
		{"clickhouse", "ALTER TABLE events DROP PROJECTION p, DROP COLUMN id", "events", safety.Destructive},
	} {
		t.Run(tc.statement, func(t *testing.T) {
			c := qt.New(t)
			got, err := safety.AssessSQL(c.Context(), builtintest.Runtime(), tc.dialect, []string{tc.statement})
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.HasLen, 1)
			c.Check(got[0].Severity, qt.Equals, tc.severity, qt.Commentf("%s", got[0].Reason))
			c.Check(got[0].Subject, qt.Contains, tc.subject)
		})
	}
}

func TestSQLServerTypeReplacementSeverity(t *testing.T) {
	c := qt.New(t)
	got, err := safety.AssessSQL(c.Context(), builtintest.Runtime(), "sqlserver", []string{"DROP TYPE [dbo].[email];", "CREATE TYPE [dbo].[email] FROM nvarchar(320) NULL;"})
	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.HasLen, 2)
	c.Assert(safety.HighestAssessment(got), qt.Equals, safety.Warning)
}
