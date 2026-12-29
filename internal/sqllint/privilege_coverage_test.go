package sqllint_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/internal/sqllint"
)

func TestLintPrivilegeCoverage(t *testing.T) {
	for _, tc := range []struct{ dialect, sql, rule string }{
		{"postgres", `REVOKE "r" FROM "m";`, sqllint.RuleUnsupportedStatement},
		{"postgres", `REVOKE ADMIN OPTION FOR "r" FROM "m";`, sqllint.RuleUnsupportedStatement},
		{"postgres", `GRANT USAGE ON TYPE mood TO r;`, sqllint.RuleUnsupportedStatement},
		{"postgres", `GRANT USAGE ON DOMAIN d TO r;`, sqllint.RuleUnsupportedStatement},
		{"postgres", `GRANT CONNECT ON DATABASE app TO r;`, sqllint.RuleUnsupportedStatement},
		{"postgres", `GRANT USAGE ON LANGUAGE plpgsql TO r;`, sqllint.RuleUnsupportedStatement},
		{"postgres", `GRANT USAGE ON FOREIGN SERVER s TO r;`, sqllint.RuleUnsupportedStatement},
		{"postgres", `GRANT SELECT ON ALL TABLES IN SCHEMA public TO r;`, sqllint.RuleUnsupportedStatement},
		{"postgres", `REVOKE SELECT ON t FROM r CASCADE;`, sqllint.RuleUnsupportedStatement},
		{"sqlserver", `DENY SELECT ON t TO r CASCADE;`, sqllint.RuleUnsupportedStatement},
		{"postgres", "GRANT SELECT ON t TO ;", sqllint.RuleParseError},
		{"postgres", "CREATE TABLE t(id int primary key, /* comment */);", sqllint.RuleParseError},
		{"sqlite", "CREATE TABLE t(id int primary key, /* comment */);", sqllint.RuleParseError},
		{"mysql", "CREATE TABLE t(id int primary key, /* comment */);", sqllint.RuleParseError},
		{"mariadb", "CREATE TABLE t(id int primary key, /* comment */);", sqllint.RuleParseError},
	} {
		t.Run(tc.dialect+"/"+tc.sql, func(t *testing.T) {
			c := qt.New(t)
			findings, err := sqllint.LintSource(t.Context(), sqllint.Source{Name: "q.sql", SQL: tc.sql}, sqllint.Options{SQL: builtintest.Runtime().SQL(), Bodies: builtintest.Runtime(), Dialect: tc.dialect})
			c.Assert(err, qt.IsNil)
			c.Assert(findings, qt.HasLen, 1)
			c.Assert(findings[0].Rule, qt.Equals, tc.rule)
		})
	}
}
