package lint_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/lintext"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/lint"
)

func TestAnalyzeFS_RunDirectives(t *testing.T) {
	c := qt.New(t)
	files := fixture(map[string]string{
		"0000000001_a.up.sql":   "-- +ptah no_transactions\nCREATE TABLE t(id int);",
		"0000000001_a.down.sql": "-- +ptah lock_timeout=abc\nDROP TABLE t;",
	})
	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), files, lint.Options{Dialect: "postgres"})
	c.Assert(err, qt.IsNil)
	messages := messagesFor(analysis, "file-form/refused-file")
	c.Assert(messages, qt.HasLen, 2)
	c.Assert(messages[0]+messages[1], qt.Contains, "no_transactions")
	c.Assert(messages[0]+messages[1], qt.Contains, "lock_timeout")
}

func TestAddColumnRequiresValues(t *testing.T) {
	for _, definition := range []string{"int NOT NULL", "int PRIMARY KEY", "int NOT NULL DEFAULT NULL", "int NOT NULL DEFAULT (NULL)"} {
		t.Run(definition, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(analyzeGap(c, "postgres", "ALTER TABLE orders ADD COLUMN c "+definition+";"), qt.Contains, "data-dependent/add-not-null-column")
		})
	}
}

func TestAddColumnRequiresValues_Exempt(t *testing.T) {
	for _, definition := range []string{"int NOT NULL GENERATED ALWAYS AS IDENTITY", "int NOT NULL GENERATED ALWAYS AS (total+1) STORED", "serial NOT NULL", "int CHECK (c IS NOT NULL OR total > 0)", "int NOT NULL DEFAULT 1"} {
		t.Run(definition, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(analyzeGap(c, "postgres", "ALTER TABLE orders ADD COLUMN c "+definition+";"), qt.Not(qt.Contains), "data-dependent/add-not-null-column")
		})
	}
}

func TestAtlasAddedGeneratedColumnStillReportsMF103(t *testing.T) {
	c := qt.New(t)
	opts := gapOptions("postgres")
	opts.Compatibility = lint.CompatibilityProfileAtlas
	files := fixture(gapFS("ALTER TABLE orders ADD COLUMN c int NOT NULL GENERATED ALWAYS AS IDENTITY;"))
	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), files, opts)
	c.Assert(err, qt.IsNil)
	c.Assert(rulesOf(analysis.Findings()), qt.Contains, "data-dependent/add-not-null-column")
}

func TestTriggerSpellings(t *testing.T) {
	for _, prefix := range []string{"CREATE TRIGGER", "CREATE OR REPLACE TRIGGER", "CREATE CONSTRAINT TRIGGER"} {
		t.Run(prefix, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(analyzeGap(c, "postgres", prefix+" t AFTER INSERT ON orders FOR EACH ROW EXECUTE FUNCTION f();"), qt.Contains, "locking/create-trigger")
		})
	}
}

func TestModifyCollation(t *testing.T) {
	for _, row := range []struct{ collation, code string }{
		{"utf8mb4_unicode_ci", "rewrite/alter-column-type"},
		{"utf8_general_ci", "rewrite/alter-column-type"},
		{"latin1_general_ci", "rewrite/in-place-column-change"},
	} {
		t.Run(row.collation, func(t *testing.T) {
			c := qt.New(t)
			column := costCollated("note", "varchar(10)", "latin1", "latin1", "latin1_swedish_ci", "latin1_swedish_ci")
			analysis := analyzeInPlace(c, "mysql", "ALTER TABLE orders MODIFY note VARCHAR(10) COLLATE "+row.collation+";", []lintext.BaselineColumn{column}, nil)
			c.Assert(rulesOf(analysis.Findings()), qt.Contains, row.code)
		})
	}
}
