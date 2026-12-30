package lint_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/migration/lint"
	"ptah.run/migration/migrationfile"
)

// uniqueFS is the fixture the unique-index cases analyze: an existing table
// in file 1, then the migration under test in file 2, so a table or column
// the migration itself creates is one file 2 spells out.
func uniqueFS(migration string) map[string]string {
	return map[string]string{
		"1_base.sql":   "CREATE TABLE orders (id int, email varchar(100), code varchar(10));",
		"2_change.sql": migration,
	}
}

func analyzeUnique(c *qt.C, dialect, migration string) lint.Analysis {
	c.Helper()
	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(uniqueFS(migration)), lint.Options{
		Dialect:   dialect,
		DirFormat: migrationfile.DirFormatAtlas,
		Selection: lint.VersionSelection{Versions: []int64{2}, Restricted: true},
	})
	c.Assert(err, qt.IsNil)
	return analysis
}

// uniqueCodes keeps the codes of this family, so a quiet case asserts that
// the unique-index rules said nothing rather than that locking/create-index or locking/add-unique-constraint fell
// silent on a statement they still describe.
func uniqueCodes(codes []string) []string {
	var kept []string
	for _, code := range codes {
		if code == "data-dependent/add-unique-index" || code == "data-dependent/rebuild-index-as-unique" {
			kept = append(kept, code)
		}
	}
	return kept
}

// TestUniqueIndexAddedRule_ReportsTheBuildOverExistingRows pins data-dependent/add-unique-index to
// every spelling that builds a unique index over rows the table already
// holds, with the query that settles the risk.
func TestUniqueIndexAddedRule_ReportsTheBuildOverExistingRows(t *testing.T) {
	tests := []struct {
		name      string
		dialect   string
		migration string
		want      []string
	}{
		{name: "NULLS NOT DISTINCT", dialect: "postgres", migration: "ALTER TABLE orders ADD CONSTRAINT uq UNIQUE NULLS NOT DISTINCT (email);", want: []string{"ADD UNIQUE uq", "GROUP BY email"}},
		{name: "expression", dialect: "postgres", migration: "CREATE UNIQUE INDEX uq ON orders ((lower(email)));", want: []string{"GROUP BY lower(email)"}},
		{name: "function", dialect: "postgres", migration: "CREATE UNIQUE INDEX uq ON orders (lower(email));", want: []string{"GROUP BY lower(email)"}},
		{name: "mixed", dialect: "postgres", migration: "CREATE UNIQUE INDEX uq ON orders (id,(lower(email)));", want: []string{"GROUP BY id, lower(email)"}},
		{name: "mysql expression", dialect: "mysql", migration: "CREATE UNIQUE INDEX uq ON orders ((lower(email)));", want: []string{"GROUP BY lower(email)"}},
		{name: "btree", dialect: "mysql", migration: "CREATE UNIQUE INDEX uq USING BTREE ON orders(email);", want: []string{"CREATE UNIQUE INDEX uq"}},
		{name: "nonclustered", dialect: "sqlserver", migration: "ALTER TABLE orders ADD CONSTRAINT uq UNIQUE NONCLUSTERED(email);", want: []string{"ADD UNIQUE uq"}},
		{name: "backfill", dialect: "postgres", migration: "ALTER TABLE orders ADD COLUMN slug text; UPDATE orders SET slug=lower(name); CREATE UNIQUE INDEX uq ON orders(slug);", want: []string{"GROUP BY slug"}},
		{name: "insert", dialect: "postgres", migration: "CREATE TABLE t(id int,slug text); INSERT INTO t SELECT id,lower(name) FROM orders; CREATE UNIQUE INDEX uq ON t(slug);", want: []string{"GROUP BY slug"}},
		{name: "CTAS", dialect: "postgres", migration: "CREATE TABLE t AS SELECT * FROM orders; CREATE UNIQUE INDEX uq ON t(slug);", want: []string{"GROUP BY slug"}},
		{name: "volatile default", dialect: "postgres", migration: "ALTER TABLE orders ADD COLUMN p uuid NOT NULL DEFAULT gen_random_uuid(); CREATE UNIQUE INDEX uq ON orders(p);", want: []string{"Nothing in the migration"}},
		{name: "composite", dialect: "postgres", migration: "ALTER TABLE orders ADD COLUMN p text DEFAULT 'x'; CREATE UNIQUE INDEX uq ON orders(id,p);", want: []string{"Nothing in the migration"}},
		{name: "generated", dialect: "postgres", migration: "ALTER TABLE orders ADD COLUMN p text GENERATED ALWAYS AS (lower(name)) STORED; CREATE UNIQUE INDEX uq ON orders(p);", want: []string{"Nothing in the migration"}},
		{
			name:      "CREATE UNIQUE INDEX",
			dialect:   "postgres",
			migration: "CREATE UNIQUE INDEX orders_email ON orders (email);",
			want: []string{
				"CREATE UNIQUE INDEX orders_email builds over the rows orders already holds and fails on the first duplicate it meets",
				"SELECT email, COUNT(*) FROM orders GROUP BY email HAVING COUNT(*) > 1",
				"rows where every key column is NULL do not collide",
			},
		},
		{
			name:      "CONCURRENTLY names what a failure leaves behind",
			dialect:   "postgres",
			migration: "CREATE UNIQUE INDEX CONCURRENTLY orders_email ON orders (email);",
			want:      []string{"a CONCURRENTLY build that fails leaves an invalid index of that name behind, which must be dropped before the retry"},
		},
		{
			name:      "an unnamed index",
			dialect:   "postgres",
			migration: "CREATE UNIQUE INDEX ON orders (email);",
			want:      []string{"CREATE UNIQUE INDEX builds over the rows orders already holds"},
		},
		{
			name:      "a composite key lists every column",
			dialect:   "postgres",
			migration: "CREATE UNIQUE INDEX orders_key ON orders USING btree (email, code DESC);",
			want:      []string{"SELECT email, code, COUNT(*) FROM orders GROUP BY email, code HAVING COUNT(*) > 1"},
		},
		{
			name:      "ADD CONSTRAINT UNIQUE",
			dialect:   "postgres",
			migration: "ALTER TABLE orders ADD CONSTRAINT orders_email UNIQUE (email);",
			want:      []string{"ADD UNIQUE orders_email builds over the rows orders already holds"},
		},
		{
			name:      "MySQL ADD UNIQUE KEY",
			dialect:   "mysql",
			migration: "ALTER TABLE orders ADD UNIQUE KEY orders_email (email);",
			want:      []string{"ADD UNIQUE orders_email builds over the rows orders already holds", "MySQL and MariaDB: Duplicate entry for key"},
		},
		{
			name:      "MySQL ADD UNIQUE INDEX without a name",
			dialect:   "mariadb",
			migration: "ALTER TABLE orders ADD UNIQUE INDEX (email);",
			want:      []string{"ADD UNIQUE builds over the rows orders already holds"},
		},
		{
			name:      "SQLite",
			dialect:   "sqlite",
			migration: "CREATE UNIQUE INDEX orders_email ON orders (email);",
			want:      []string{"fails on the first duplicate it meets"},
		},
		{
			name:      "a column added in this file with a DEFAULT holds the same value in every row",
			dialect:   "postgres",
			migration: "ALTER TABLE orders ADD COLUMN slug varchar(20) DEFAULT 'x';\nCREATE UNIQUE INDEX orders_slug ON orders (slug);",
			want:      []string{"Every existing row holds the DEFAULT this migration gives the column, so the build fails as soon as two rows exist"},
		},
		{
			name:      "a key mixing an added column with an existing one is judged on the existing one",
			dialect:   "postgres",
			migration: "ALTER TABLE orders ADD COLUMN slug varchar(20);\nCREATE UNIQUE INDEX orders_slug ON orders (email, slug);",
			want:      []string{"Nothing in the migration says whether email, slug is unique today"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			analysis := analyzeUnique(c, test.dialect, test.migration)
			c.Assert(uniqueCodes(rulesOf(analysis.Findings())), qt.DeepEquals, []string{"data-dependent/add-unique-index"})
			message := messageOf(analysis.Findings(), "data-dependent/add-unique-index")
			for _, want := range test.want {
				c.Assert(message, qt.Contains, want)
			}
		})
	}
}

// TestUniqueIndexAddedRule_NullsNotDistinctWithdrawsTheNullExemption: under
// NULLS NOT DISTINCT two NULLs collide, so the message stops saying they do
// not, and a column added without a DEFAULT is no longer exempt.
func TestUniqueIndexAddedRule_NullsNotDistinctWithdrawsTheNullExemption(t *testing.T) {
	c := qt.New(t)

	analysis := analyzeUnique(c, "postgres",
		"ALTER TABLE orders ADD COLUMN slug varchar(20);\nCREATE UNIQUE INDEX orders_slug ON orders (slug) NULLS NOT DISTINCT;")

	c.Assert(uniqueCodes(rulesOf(analysis.Findings())), qt.DeepEquals, []string{"data-dependent/add-unique-index"})
	c.Assert(messageOf(analysis.Findings(), "data-dependent/add-unique-index"), qt.Not(qt.Contains), "do not collide")
}

// TestUniqueIndexAddedRule_StaysQuietWhereNoRowCanCollide holds the two
// facts the file knows without a database, and the shapes that build no
// index at all.
func TestUniqueIndexAddedRule_StaysQuietWhereNoRowCanCollide(t *testing.T) {
	tests := []struct {
		name      string
		dialect   string
		migration string
	}{
		{name: "null default", dialect: "postgres", migration: "ALTER TABLE orders ADD COLUMN p text DEFAULT NULL; CREATE UNIQUE INDEX uq ON orders(p);"},
		{name: "identity", dialect: "postgres", migration: "ALTER TABLE orders ADD COLUMN p bigint GENERATED BY DEFAULT AS IDENTITY; CREATE UNIQUE INDEX uq ON orders(p);"},
		{
			name:      "a table this migration creates holds no rows",
			dialect:   "postgres",
			migration: "CREATE TABLE invoices (id int, number text);\nCREATE UNIQUE INDEX invoices_number ON invoices (number);",
		},
		{
			name:      "a schema-qualified table this migration creates",
			dialect:   "postgres",
			migration: "CREATE TABLE app.invoices (id int, number text);\nCREATE UNIQUE INDEX invoices_number ON app.invoices (number);",
		},
		{
			name:      "a column added without a DEFAULT holds NULL in every row",
			dialect:   "postgres",
			migration: "ALTER TABLE orders ADD COLUMN slug varchar(20);\nCREATE UNIQUE INDEX orders_slug ON orders (slug);",
		},
		{
			name:      "the same through ADD UNIQUE on MySQL",
			dialect:   "mysql",
			migration: "ALTER TABLE orders ADD COLUMN slug varchar(20);\nALTER TABLE orders ADD UNIQUE KEY orders_slug (slug);",
		},
		{
			name:      "a plain index",
			dialect:   "postgres",
			migration: "CREATE INDEX orders_email ON orders (email);",
		},
		{
			name:      "a unique constraint attached to an index that already exists",
			dialect:   "postgres",
			migration: "ALTER TABLE orders ADD CONSTRAINT orders_email UNIQUE USING INDEX orders_email_idx;",
		},
		{
			name:      "a unique constraint declared in CREATE TABLE meets no rows",
			dialect:   "postgres",
			migration: "CREATE TABLE invoices (id int, number text, UNIQUE (number));",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			analysis := analyzeUnique(c, test.dialect, test.migration)
			c.Assert(uniqueCodes(rulesOf(analysis.Findings())), qt.HasLen, 0)
		})
	}
}

// TestIndexMadeUniqueRule_ReportsTheReplacement pins data-dependent/rebuild-index-as-unique to an index the
// file drops and rebuilds as unique under the same name.
func TestIndexMadeUniqueRule_ReportsTheReplacement(t *testing.T) {
	tests := []struct {
		name      string
		dialect   string
		migration string
		want      []string
	}{
		{
			name:      "PostgreSQL DROP INDEX then CREATE UNIQUE INDEX",
			dialect:   "postgres",
			migration: "DROP INDEX orders_email;\nCREATE UNIQUE INDEX orders_email ON orders (email);",
			want: []string{
				"CREATE UNIQUE INDEX orders_email replaces the index orders_email dropped earlier with a unique one over the rows orders already holds",
				"which also leaves the table without the index it had",
				"build the unique index CONCURRENTLY under a new name first",
			},
		},
		{
			name:      "a schema-qualified drop",
			dialect:   "postgres",
			migration: "DROP INDEX IF EXISTS public.orders_email;\nCREATE UNIQUE INDEX orders_email ON orders (email);",
			want:      []string{"replaces the index orders_email dropped earlier"},
		},
		{
			name:      "MySQL in one statement",
			dialect:   "mysql",
			migration: "ALTER TABLE orders DROP INDEX orders_email, ADD UNIQUE INDEX orders_email (email);",
			want:      []string{"ADD UNIQUE orders_email replaces the index orders_email dropped earlier"},
		},
		{
			name:      "MySQL across two statements",
			dialect:   "mysql",
			migration: "ALTER TABLE orders DROP KEY orders_email;\nALTER TABLE orders ADD UNIQUE KEY orders_email (email);",
			want:      []string{"replaces the index orders_email dropped earlier"},
		},
		{
			name:      "a constraint dropped and rebuilt as unique",
			dialect:   "postgres",
			migration: "ALTER TABLE orders DROP CONSTRAINT orders_email;\nALTER TABLE orders ADD CONSTRAINT orders_email UNIQUE (email);",
			want:      []string{"ADD UNIQUE orders_email replaces the index orders_email dropped earlier"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			analysis := analyzeUnique(c, test.dialect, test.migration)
			c.Assert(uniqueCodes(rulesOf(analysis.Findings())), qt.DeepEquals, []string{"data-dependent/rebuild-index-as-unique"})
			message := messageOf(analysis.Findings(), "data-dependent/rebuild-index-as-unique")
			for _, want := range test.want {
				c.Assert(message, qt.Contains, want)
			}
		})
	}
}

func TestIndexMadeUniqueRule_LeavesOtherBuildsToMF101(t *testing.T) {
	tests := []struct {
		name      string
		dialect   string
		migration string
	}{
		{
			name:      "a different index dropped",
			dialect:   "postgres",
			migration: "DROP INDEX orders_code;\nCREATE UNIQUE INDEX orders_email ON orders (email);",
		},
		{
			name:      "the drop comes after the build",
			dialect:   "postgres",
			migration: "CREATE UNIQUE INDEX orders_email ON orders (email);\nDROP INDEX orders_email_old;",
		},
		{
			name:      "an unnamed unique index cannot replace anything by name",
			dialect:   "postgres",
			migration: "DROP INDEX orders_email;\nCREATE UNIQUE INDEX ON orders (email);",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			analysis := analyzeUnique(c, test.dialect, test.migration)
			c.Assert(uniqueCodes(rulesOf(analysis.Findings())), qt.DeepEquals, []string{"data-dependent/add-unique-index"})
		})
	}
}

// TestUniqueRules_SitBesideTheLockRules: the failure data-dependent/add-unique-index names and the
// lock locking/add-unique-constraint names are two hazards of one statement, and both are reported.
func TestUniqueRules_SitBesideTheLockRules(t *testing.T) {
	c := qt.New(t)

	analysis := analyzeUnique(c, "postgres", "ALTER TABLE orders ADD CONSTRAINT orders_email UNIQUE (email);")

	c.Assert(rulesOf(analysis.Findings()), qt.DeepEquals, []string{"data-dependent/add-unique-index", "locking/add-unique-constraint"})
	c.Assert(analysis.Findings()[0].Context.Subjects, qt.DeepEquals, []lint.Subject{
		{Kind: lint.SubjectIndex, Name: "orders_email", Parent: "orders"},
		{Kind: lint.SubjectColumn, Name: "email", Parent: "orders"},
	})
}

// TestFileFormRules_CarryTheConventionSuffix pins the identifiers the
// missing-down and empty-file rules report under, which the Atlas checks
// data-dependent/add-unique-index and data-dependent/rebuild-index-as-unique took over.
func TestFileFormRules_CarryTheConventionSuffix(t *testing.T) {
	c := qt.New(t)

	findings, err := lint.LintFS(c.Context(), builtintest.Runtime(), fixture(map[string]string{
		"0000000001_orphan.up.sql":  "CREATE TABLE t (id INT);\n",
		"0000000002_empty.up.sql":   "-- nothing\n",
		"0000000002_empty.down.sql": "-- nothing\n",
	}), lint.Options{})

	c.Assert(err, qt.IsNil)
	c.Assert(rulesOf(findings), qt.DeepEquals, []string{"file-form/missing-down", "file-form/empty-migration"})
}

func TestInlineColumnConstraints(t *testing.T) {
	for _, test := range []struct {
		name, dialect, clause string
		rules                 []string
	}{
		{"unique", "postgres", "COLUMN c int DEFAULT 1 UNIQUE", []string{"data-dependent/add-unique-index", "locking/add-unique-constraint"}},
		{"check", "postgres", "COLUMN c int DEFAULT 0 CONSTRAINT positive CHECK (c > 0)", []string{"locking/add-check"}},
		{"reference", "postgres", "c int DEFAULT 1 REFERENCES o(id)", []string{"locking/add-foreign-key"}},
		{"reference lock", "postgres", "COLUMN c int REFERENCES o(id)", []string{"locking/add-foreign-key"}},
		{"nullable", "postgres", "COLUMN c int UNIQUE CHECK (c>0)", nil},
		{"null default", "postgres", "COLUMN c int DEFAULT NULL UNIQUE", nil},
		{"expression", "postgres", "COLUMN c int DEFAULT (f(UNIQUE,CHECK,REFERENCES))", nil},
		{"mysql", "mysql", "COLUMN c int DEFAULT 1 UNIQUE", []string{"data-dependent/add-unique-index"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			actual := analyzeUnique(c, test.dialect, "ALTER TABLE orders ADD "+test.clause+";")
			constraints := inlineConstraintRules(rulesOf(actual.Findings()))
			c.Assert(constraints, qt.DeepEquals, test.rules)
		})
	}
}

// Ignore independent findings on the addition of the column itself.
func inlineConstraintRules(rules []string) []string {
	var constraints []string
	for _, rule := range rules {
		switch rule {
		case "data-dependent/add-unique-index", "locking/add-unique-constraint", "locking/add-check", "locking/add-foreign-key":
			constraints = append(constraints, rule)
		}
	}
	return constraints
}

func TestNewTableHazards(t *testing.T) {
	for _, tc := range []struct {
		dialect, sql, rule string
		warn               bool
	}{
		{"postgres", "CREATE TABLE t AS SELECT * FROM orders; ALTER TABLE t ADD COLUMN x int NOT NULL;", "data-dependent/add-not-null-column", true},
		{"postgres", "CREATE TABLE t(id int); ALTER TABLE t ADD CONSTRAINT ck CHECK(id>0);", "locking/add-check", false},
		{"postgres", "CREATE TABLE p(id int PRIMARY KEY); CREATE TABLE t(id int); ALTER TABLE t ADD CONSTRAINT fk FOREIGN KEY(id) REFERENCES p(id);", "locking/add-foreign-key", false},
		{"postgres", "CREATE TABLE t(id int); ALTER TABLE t ADD CONSTRAINT fk FOREIGN KEY(id) REFERENCES p(id);", "locking/add-foreign-key", true},
		{"postgres", "CREATE TABLE t(id int); ALTER TABLE t ADD CONSTRAINT uq UNIQUE(id);", "locking/add-unique-constraint", false},
		{"postgres", "CREATE TABLE t(id int); ALTER TABLE t ADD PRIMARY KEY(id);", "locking/add-primary-key", false},
		{"postgres", "CREATE TABLE t(id int); ALTER TABLE t ALTER id SET NOT NULL;", "locking/set-not-null", false},
		{"postgres", "CREATE TABLE t(id int); ALTER TABLE t ALTER id TYPE bigint;", "data-dependent/alter-column-type", false},
		{"postgres", "CREATE TABLE t(id int); CREATE TRIGGER tr AFTER INSERT ON t FOR EACH ROW EXECUTE FUNCTION f();", "locking/create-trigger", false},
		{"postgres", "CREATE TABLE t(id int); ALTER TABLE t ADD COLUMN x int GENERATED ALWAYS AS (id*2) STORED;", "rewrite/add-stored-generated-column", false},
		{"postgres", "CREATE TABLE t(id int); ALTER TABLE t SET UNLOGGED;", "rewrite/set-persistence", false},
		{"postgres", "CREATE TABLE IF NOT EXISTS t(id int); CREATE INDEX i ON t(id);", "locking/create-index", true},
		{"mysql", "CREATE TABLE t(id int); ALTER TABLE t ADD PRIMARY KEY(id);", "rewrite/add-primary-key", false},
		{"mysql", "CREATE TABLE t(id int); ALTER TABLE t ADD CONSTRAINT ck CHECK(id>0);", "locking/add-check", false},
	} {
		t.Run(tc.dialect+tc.rule, func(t *testing.T) {
			c := qt.New(t)
			analysis := analyzeUnique(c, tc.dialect, tc.sql)
			c.Assert(slices.Contains(rulesOf(analysis.Findings()), tc.rule), qt.Equals, tc.warn)
		})
	}
}

func TestNewTableQueryHazards(t *testing.T) {
	for _, tc := range []struct {
		name, create string
		warn         bool
	}{
		{"table", "CREATE TABLE t AS TABLE users;", true},
		{"values", "CREATE TABLE t(slug) AS VALUES ('a'), ('a');", true},
		{"parenthesized", "CREATE TABLE t AS (TABLE users);", true},
		{"generated column", "CREATE TABLE t(id int, slug int GENERATED ALWAYS AS (id * 2) STORED);", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			analysis := analyzeUnique(c, "postgres", tc.create+" CREATE UNIQUE INDEX uq ON t(slug); ALTER TABLE t ADD COLUMN x int NOT NULL;")
			rules := rulesOf(analysis.Findings())
			c.Assert(slices.Contains(rules, "data-dependent/add-unique-index"), qt.Equals, tc.warn)
			c.Assert(slices.Contains(rules, "data-dependent/add-not-null-column"), qt.Equals, tc.warn)
		})
	}
}

func TestMySQLImplicitFillUniqueRisk(t *testing.T) {
	for _, tc := range []struct {
		name, sql  string
		fill, warn bool
	}{
		{"implicit zero", "ALTER TABLE t ADD COLUMN n INT NOT NULL; CREATE UNIQUE INDEX uq ON t(n);", true, true},
		{"implicit empty string", "ALTER TABLE t ADD COLUMN n VARCHAR(20) NOT NULL; ALTER TABLE t ADD UNIQUE KEY uq(n);", true, true},
		{"inline", "ALTER TABLE t ADD COLUMN n INT NOT NULL UNIQUE;", true, true},
		{"nullable", "ALTER TABLE t ADD COLUMN n INT; CREATE UNIQUE INDEX uq ON t(n);", false, false},
		{"nullable inline", "ALTER TABLE t ADD COLUMN n INT UNIQUE;", false, false},
		{"auto increment", "ALTER TABLE t ADD COLUMN n INT NOT NULL AUTO_INCREMENT UNIQUE;", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			rules := rulesOf(analyzeUnique(c, "mysql", tc.sql).Findings())
			c.Assert(slices.Contains(rules, "data-dependent/implicit-fill"), qt.Equals, tc.fill)
			c.Assert(slices.Contains(rules, "data-dependent/add-unique-index"), qt.Equals, tc.warn)
		})
	}
}
