package lint_test

import (
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/migration/lint"
)

// TestLintFS_AnotherSpellingOfAStatementIsJudgedTheSame lints a statement
// beside the form its engine spells another way: with a plural TABLES, with a
// word between ALTER and TABLE, or with an option after the table. The server
// makes the same change for both, so the reports are the same.
func TestLintFS_AnotherSpellingOfAStatementIsJudgedTheSame(t *testing.T) {
	for _, test := range []struct{ name, dialect, plain, spelled string }{
		{"DROP TABLES", "mysql", "DROP TABLE users, orders;", "DROP TABLES users, orders;"},
		{"DROP TABLES on MariaDB", "mariadb", "DROP TABLE users;", "DROP TABLES users;"},
		{"RENAME TABLES", "mysql", "RENAME TABLE users TO accounts, a TO b;", "RENAME TABLES users TO accounts, a TO b;"},
		{"no dialect", "", "DROP TABLE users;", "DROP TABLES users;"},
		{"no dialect, ONLINE", "", "ALTER TABLE users DROP COLUMN email;", "ALTER ONLINE TABLE users DROP COLUMN email;"},
		{"ONLINE", "mariadb", "ALTER TABLE users RENAME TO accounts;", "ALTER ONLINE TABLE users RENAME TO accounts;"},
		{"IGNORE", "mariadb", "ALTER TABLE users MODIFY email VARCHAR(10) NOT NULL;", "ALTER IGNORE TABLE users MODIFY email VARCHAR(10) NOT NULL;"},
		{"WAIT", "mariadb", "ALTER TABLE users DROP COLUMN a, DROP COLUMN b;", "ALTER TABLE users WAIT 10 DROP COLUMN a, DROP COLUMN b;"},
		{"NOWAIT", "mariadb", "ALTER TABLE users ADD FOREIGN KEY (a) REFERENCES t (id);", "ALTER TABLE users NOWAIT ADD FOREIGN KEY (a) REFERENCES t (id);"},
		{"a cluster", "clickhouse", "ALTER TABLE db.users DROP COLUMN email;", "ALTER TABLE db.users ON CLUSTER main DROP COLUMN email;"},
		{"WITH CHECK", "sqlserver",
			"ALTER TABLE dbo.users ADD CONSTRAINT uq UNIQUE (email);", "ALTER TABLE dbo.users WITH CHECK ADD CONSTRAINT uq UNIQUE (email);"},
		{"WITH NOCHECK", "sqlserver",
			"ALTER TABLE dbo.users ADD email NVARCHAR(10) NOT NULL;", "ALTER TABLE dbo.users WITH NOCHECK ADD email NVARCHAR(10) NOT NULL;"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			codes := func(sql string) []string {
				files := fstest.MapFS{"0000000001_x.up.sql": {Data: []byte(sql)}, "0000000001_x.down.sql": {Data: []byte("SELECT 1;")}}
				findings, err := lint.LintFS(c.Context(), builtintest.Runtime(), files, lint.Options{Dialect: test.dialect})
				c.Assert(err, qt.IsNil)
				found := make([]string, 0, len(findings))
				for _, finding := range findings {
					found = append(found, finding.Rule+" "+finding.Message)
				}
				return found
			}

			want := codes(test.plain)
			c.Assert(want, qt.Not(qt.HasLen), 0)
			c.Assert(codes(test.spelled), qt.DeepEquals, want)
		})
	}
}
