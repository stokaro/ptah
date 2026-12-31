package lint_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/lintext"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/lint"
	"ptah.run/migration/migrationfile"
)

// analyzeInPlace lints one migration against the cost fixture with the
// state and keys the row supplies.
func analyzeInPlace(c *qt.C, dialect, alter string, columns []lintext.BaselineColumn, indexes []lintext.BaselineIndex) lint.Analysis {
	c.Helper()
	analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(costFS(alter)), lint.Options{
		Dialect:         dialect,
		DirFormat:       migrationfile.DirFormatAtlas,
		Selection:       lint.VersionSelection{Versions: []int64{2}, Restricted: true},
		Baseline:        columns,
		BaselineIndexes: indexes,
	})
	c.Assert(err, qt.IsNil)
	return analysis
}

func inPlaceCodes(codes []string) []string {
	var kept []string
	for _, code := range codes {
		if code == "rewrite/in-place-column-change" {
			kept = append(kept, code)
		}
	}
	return kept
}

// nullableTotal is the cost fixture's total column as a nullable INT with
// no default, and notNullTotal the same column NOT NULL.
func nullableTotal() lintext.BaselineColumn { return costColumn("total", "int", "", "latin1") }

func notNullTotal() lintext.BaselineColumn {
	column := costColumn("total", "int", "", "latin1")
	column.NotNull = true
	return column
}

// TestInPlaceRule_NamesWhatMySQLAppliesWithoutACopy pins rewrite/in-place-column-change to the
// statements the measurement classifies as in place, with the algorithm
// each part takes.
func TestInPlaceRule_NamesWhatMySQLAppliesWithoutACopy(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		alter   string
		columns []lintext.BaselineColumn
		want    []string
	}{
		{
			name:    "a VARCHAR widened within one length-prefix class",
			dialect: "mysql",
			alter:   "ALTER TABLE orders MODIFY note VARCHAR(20);",
			columns: []lintext.BaselineColumn{costColumn("note", "varchar(10)", "latin1", "latin1")},
			want: []string{
				"MODIFY COLUMN orders.note widens a VARCHAR within one length-prefix class, in place with writes allowed (INPLACE with LOCK=NONE on MySQL, INSTANT on MariaDB)",
				"Nothing in the statement copies the table or blocks writes",
			},
		},
		{
			name:    "NOT NULL added on a nullable column rebuilds in place",
			dialect: "mysql",
			alter:   "ALTER TABLE orders MODIFY total INT NOT NULL;",
			columns: []lintext.BaselineColumn{nullableTotal()},
			want:    []string{"MODIFY COLUMN orders.total sets NOT NULL, which rebuilds the table in place with writes allowed (INPLACE, LOCK=NONE) and fails on a NULL row"},
		},
		{
			name:    "NOT NULL dropped by a restatement rebuilds in place",
			dialect: "mariadb",
			alter:   "ALTER TABLE orders MODIFY total INT;",
			columns: []lintext.BaselineColumn{notNullTotal()},
			want:    []string{"drops NOT NULL, which rebuilds the table in place with writes allowed (INPLACE, LOCK=NONE)"},
		},
		{
			name:    "DEFAULT and COMMENT are metadata but moving a column may rebuild",
			dialect: "mysql",
			alter:   "ALTER TABLE orders MODIFY total INT DEFAULT 0 COMMENT 'c' AFTER id;",
			columns: []lintext.BaselineColumn{nullableTotal()},
			want:    []string{"position, which can rebuild the table in place with writes allowed", "changes the DEFAULT, COMMENT as metadata (ALGORITHM=INSTANT)"},
		},
		{
			name:    "a parenthesized DEFAULT expression",
			dialect: "mysql",
			alter:   "ALTER TABLE orders MODIFY total INT DEFAULT (1 + 2) INVISIBLE;",
			columns: []lintext.BaselineColumn{nullableTotal()},
			want:    []string{"changes the DEFAULT, visibility as metadata (ALGORITHM=INSTANT)"},
		},
		{
			name:    "a CHANGE that renames",
			dialect: "mysql",
			alter:   "ALTER TABLE orders CHANGE total amount INT;",
			columns: []lintext.BaselineColumn{nullableTotal()},
			want:    []string{"CHANGE COLUMN orders.amount changes the name as metadata (ALGORITHM=INSTANT)"},
		},
		{
			name:    "two clauses, each in place",
			dialect: "mysql",
			alter:   "ALTER TABLE orders MODIFY total INT NOT NULL, MODIFY note VARCHAR(20);",
			columns: []lintext.BaselineColumn{nullableTotal(), costColumn("note", "varchar(10)", "latin1", "latin1")},
			want:    []string{"sets NOT NULL", "widens a VARCHAR within one length-prefix class"},
		},
		{
			name:    "utf8mb3 to utf8mb4 on a short VARCHAR no key covers",
			dialect: "mysql",
			alter:   "ALTER TABLE orders MODIFY note VARCHAR(10) CHARACTER SET utf8mb4;",
			columns: []lintext.BaselineColumn{costColumn("note", "varchar(10)", "utf8mb3", "utf8mb3")},
			want:    []string{"converts varchar(10) from utf8mb3 to utf8mb4", "in place with writes allowed"},
		},
		{
			name:    "utf8mb3 to utf8mb4 on a TEXT no key covers",
			dialect: "mysql",
			alter:   "ALTER TABLE orders MODIFY body TEXT CHARACTER SET utf8mb4;",
			columns: []lintext.BaselineColumn{costColumn("body", "text", "utf8mb3", "utf8mb3")},
			want:    []string{"converts text from utf8mb3 to utf8mb4", "in place with writes allowed (INPLACE with LOCK=NONE on MySQL, INSTANT on MariaDB)"},
		},
		{
			name:    "a CONVERT whose every column converts in place",
			dialect: "mysql",
			alter:   "ALTER TABLE orders CONVERT TO CHARACTER SET utf8mb4;",
			columns: []lintext.BaselineColumn{costColumn("note", "varchar(10)", "utf8mb3", "utf8mb3"), costColumn("body", "varchar(20)", "utf8mb3", "utf8mb3")},
			want:    []string{"CONVERT TO CHARACTER SET utf8mb4 on orders converts 2 columns in place, with writes allowed", "note (converts varchar(10) from utf8mb3 to utf8mb4"},
		},
		{
			name:    "a CONVERT that re-encodes no column",
			dialect: "mariadb",
			alter:   "ALTER TABLE orders CONVERT TO CHARACTER SET utf8mb4;",
			columns: []lintext.BaselineColumn{nullableTotal()},
			want:    []string{"re-encodes no column, so nothing is copied and writes are allowed (INPLACE with LOCK=NONE on MySQL, INSTANT on MariaDB)"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			analysis := analyzeInPlace(c, test.dialect, test.alter, test.columns, nil)
			c.Assert(inPlaceCodes(rulesOf(analysis.Findings())), qt.DeepEquals, []string{"rewrite/in-place-column-change"})
			message := messageOf(analysis.Findings(), "rewrite/in-place-column-change")
			for _, want := range test.want {
				c.Assert(message, qt.Contains, want)
			}
			c.Assert(rulesOf(analysis.Findings()), qt.Not(qt.Contains), "data-dependent/alter-column-type")
			c.Assert(rulesOf(analysis.Findings()), qt.Not(qt.Contains), "locking/blocking-alter-table")
		})
	}
}

// TestInPlaceRule_StaysQuietWhereTheStatementIsNotJudged pins the fail-closed
// side: a copy, an attribute outside the measured set, a clause of another
// kind, a keyed conversion, an engine-dependent answer with no engine, and
// no state.
func TestInPlaceRule_StaysQuietWhereTheStatementIsNotJudged(t *testing.T) {
	fullTextKey := lintext.BaselineIndex{Version: 2, Table: "orders", Name: "k", Parts: []lintext.BaselineIndexPart{{Column: "note"}}, Method: "FULLTEXT"}
	autoTotal := notNullTotal()
	autoTotal.AutoIncrement = true
	generatedTotal := nullableTotal()
	generatedTotal.Generated = true
	tests := []struct {
		name    string
		dialect string
		alter   string
		columns []lintext.BaselineColumn
		indexes []lintext.BaselineIndex
	}{
		{
			name:    "a copy",
			dialect: "mysql",
			alter:   "ALTER TABLE orders MODIFY total BIGINT;",
			columns: []lintext.BaselineColumn{nullableTotal()},
		},
		{
			name:    "a copy that also changes a DEFAULT",
			dialect: "mysql",
			alter:   "ALTER TABLE orders MODIFY total BIGINT DEFAULT 0;",
			columns: []lintext.BaselineColumn{nullableTotal()},
		},
		{
			name:    "NOT NULL restated on a NOT NULL column changes nothing",
			dialect: "mysql",
			alter:   "ALTER TABLE orders MODIFY total INT NOT NULL;",
			columns: []lintext.BaselineColumn{notNullTotal()},
		},
		{
			name: "drops AUTO_INCREMENT", dialect: "mysql", alter: "ALTER TABLE orders MODIFY total INT NOT NULL COMMENT 'x';", columns: []lintext.BaselineColumn{autoTotal},
		},
		{
			name: "drops a generated expression", dialect: "mysql", alter: "ALTER TABLE orders CHANGE total total INT COMMENT 'x';", columns: []lintext.BaselineColumn{generatedTotal},
		},
		{
			name:    "AUTO_INCREMENT is outside the measured set",
			dialect: "mysql",
			alter:   "ALTER TABLE orders MODIFY total INT AUTO_INCREMENT;",
			columns: []lintext.BaselineColumn{nullableTotal()},
		},
		{
			name:    "ON UPDATE is outside the measured set",
			dialect: "mysql",
			alter:   "ALTER TABLE orders MODIFY total INT DEFAULT 0 ON UPDATE 1;",
			columns: []lintext.BaselineColumn{nullableTotal()},
		},
		{
			name:    "an in-place clause beside a clause of another kind",
			dialect: "mysql",
			alter:   "ALTER TABLE orders MODIFY note VARCHAR(20), ADD INDEX k_note (note);",
			columns: []lintext.BaselineColumn{costColumn("note", "varchar(10)", "latin1", "latin1")},
		},
		{
			name:    "an in-place clause beside a copy",
			dialect: "mysql",
			alter:   "ALTER TABLE orders MODIFY note VARCHAR(20), MODIFY total BIGINT;",
			columns: []lintext.BaselineColumn{costColumn("note", "varchar(10)", "latin1", "latin1"), nullableTotal()},
		},
		{
			name:    "a fully restated column changes nothing the measurement covers",
			dialect: "mysql",
			alter:   "ALTER TABLE orders MODIFY total INT;",
			columns: []lintext.BaselineColumn{nullableTotal()},
		},
		{
			name:    "a member-list change belongs to the member rules",
			dialect: "mysql",
			alter:   "ALTER TABLE orders MODIFY kind ENUM('a','b','c');",
			columns: []lintext.BaselineColumn{costColumn("kind", "enum('a','b')", "latin1", "latin1")},
		},
		{
			name:    "a keyed conversion MySQL copies for",
			dialect: "mysql",
			alter:   "ALTER TABLE orders MODIFY note VARCHAR(10) CHARACTER SET utf8mb4;",
			columns: []lintext.BaselineColumn{costColumn("note", "varchar(10)", "utf8mb3", "utf8mb3")},
			indexes: []lintext.BaselineIndex{costKey("k_note", "note")},
		},
		{
			name:    "a CONVERT with one column MySQL copies for",
			dialect: "mysql",
			alter:   "ALTER TABLE orders CONVERT TO CHARACTER SET utf8mb4;",
			columns: []lintext.BaselineColumn{costColumn("note", "varchar(10)", "utf8mb3", "utf8mb3"), costColumn("body", "text", "utf8mb3", "utf8mb3")},
		},
		{
			name:    "a CONVERT of a CHAR, for which MySQL refuses LOCK=NONE",
			dialect: "mysql",
			alter:   "ALTER TABLE orders CONVERT TO CHARACTER SET utf8mb4;",
			columns: []lintext.BaselineColumn{costColumn("note", "varchar(10)", "utf8mb3", "utf8mb3"), costColumn("body", "char(10)", "utf8mb3", "utf8mb3")},
		},
		{
			name:    "a CONVERT of a TEXT to another collation, for which MySQL refuses LOCK=NONE",
			dialect: "mysql",
			alter:   "ALTER TABLE orders CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;",
			columns: []lintext.BaselineColumn{utf8mb4Collated("body", "text", "utf8mb4_unicode_ci")},
		},
		{
			name:    "a CONVERT of a CHAR with no engine to judge it by",
			dialect: "",
			alter:   "ALTER TABLE orders CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;",
			columns: []lintext.BaselineColumn{utf8mb4Collated("body", "char(10)", "utf8mb4_unicode_ci")},
		},
		{
			name:    "a collation change under a FULLTEXT key, for which MariaDB refuses LOCK=NONE",
			dialect: "mariadb",
			alter:   "ALTER TABLE orders MODIFY note VARCHAR(10) COLLATE utf8mb4_bin;",
			columns: []lintext.BaselineColumn{utf8mb4Collated("note", "varchar(10)", "utf8mb4_unicode_ci")},
			indexes: []lintext.BaselineIndex{fullTextKey},
		},
		{
			name:    "a keyed VARCHAR widened with another collation, for which MySQL copies",
			dialect: "mysql",
			alter:   "ALTER TABLE orders MODIFY note VARCHAR(20) COLLATE utf8mb4_bin;",
			columns: []lintext.BaselineColumn{utf8mb4Collated("note", "varchar(10)", "utf8mb4_unicode_ci")},
			indexes: []lintext.BaselineIndex{costKey("k_note", "note")},
		},
		{
			name:    "utf8mb3 to the default collation of utf8mb4 in the primary key",
			dialect: "mariadb",
			alter:   "ALTER TABLE orders CONVERT TO CHARACTER SET utf8mb4;",
			columns: []lintext.BaselineColumn{costCollated("note", "varchar(10)", "utf8mb3", "utf8mb3", "utf8mb3_general_ci", "utf8mb3_general_ci")},
			indexes: []lintext.BaselineIndex{costPrimaryKey("note")},
		},
		{
			name:    "a keyed collation change with no engine to judge it by",
			dialect: "",
			alter:   "ALTER TABLE orders MODIFY note VARCHAR(10) COLLATE latin1_bin;",
			columns: []lintext.BaselineColumn{costCollated("note", "varchar(10)", "latin1", "latin1", "latin1_swedish_ci", "latin1_swedish_ci")},
			indexes: []lintext.BaselineIndex{costKey("k_note", "note")},
		},
		{
			name:    "a column the state does not know",
			dialect: "mysql",
			alter:   "ALTER TABLE orders MODIFY other INT NOT NULL;",
			columns: []lintext.BaselineColumn{nullableTotal()},
		},
		{
			name:    "no state",
			dialect: "mysql",
			alter:   "ALTER TABLE orders MODIFY note VARCHAR(20);",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			analysis := analyzeInPlace(c, test.dialect, test.alter, test.columns, test.indexes)
			c.Assert(inPlaceCodes(rulesOf(analysis.Findings())), qt.HasLen, 0)
		})
	}
}

// TestInPlaceRule_NamesWhatPostgreSQLAppliesAsACatalogEdit pins rewrite/in-place-column-change to
// the statements whose every clause is a catalog edit.
func TestInPlaceRule_NamesWhatPostgreSQLAppliesAsACatalogEdit(t *testing.T) {
	tests := []struct {
		name    string
		alter   string
		columns []lintext.BaselineColumn
		indexes []lintext.BaselineIndex
		want    []string
	}{
		{
			name:    "a widening",
			alter:   "ALTER TABLE orders ALTER COLUMN note TYPE varchar(20);",
			columns: []lintext.BaselineColumn{pgColumn("note", "character varying(10)", false)},
			want: []string{
				"ALTER COLUMN orders.note TYPE character varying(20) widens a varchar; PostgreSQL applies the statement as a catalog edit: no table rewrite, no index rebuild, and no scan of the rows",
			},
		},
		{
			name:    "a widening beside SET DEFAULT and DROP NOT NULL",
			alter:   "ALTER TABLE orders ALTER COLUMN note TYPE varchar(20), ALTER COLUMN note SET DEFAULT 'n', ALTER COLUMN total DROP NOT NULL;",
			columns: []lintext.BaselineColumn{pgColumn("note", "character varying(10)", false), pgColumn("total", "integer", true)},
			want:    []string{"widens a varchar", "the 2 SET DEFAULT, DROP DEFAULT or DROP NOT NULL clauses in the same statement included"},
		},
		{
			name:    "a collation change on a column no index reads",
			alter:   `ALTER TABLE orders ALTER COLUMN body TYPE text COLLATE "C";`,
			columns: []lintext.BaselineColumn{pgCollated("body", "text", "")},
			indexes: []lintext.BaselineIndex{pgIndex("orders_note", "note")},
			want:    []string{`changes the collation from the database default to "C" on a column no index reads, which is a catalog edit`},
		},
		{
			name:    "a restated type beside a DROP DEFAULT",
			alter:   "ALTER TABLE orders ALTER COLUMN total TYPE integer, ALTER COLUMN total DROP DEFAULT;",
			columns: []lintext.BaselineColumn{pgColumn("total", "integer", false)},
			want:    []string{"ALTER TABLE orders restates its column types; PostgreSQL applies the statement as a catalog edit"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			analysis := analyzeInPlace(c, "postgres", test.alter, test.columns, test.indexes)
			c.Assert(inPlaceCodes(rulesOf(analysis.Findings())), qt.DeepEquals, []string{"rewrite/in-place-column-change"})
			message := messageOf(analysis.Findings(), "rewrite/in-place-column-change")
			for _, want := range test.want {
				c.Assert(message, qt.Contains, want)
			}
			c.Assert(rulesOf(analysis.Findings()), qt.Not(qt.Contains), "data-dependent/alter-column-type")
		})
	}
}

// TestInPlaceRule_StaysQuietWherePostgreSQLScansOrRewrites pins the
// PostgreSQL fail-closed side.
func TestInPlaceRule_StaysQuietWherePostgreSQLScansOrRewrites(t *testing.T) {
	tests := []struct {
		name    string
		alter   string
		columns []lintext.BaselineColumn
		indexes []lintext.BaselineIndex
	}{
		{
			name:    "a rewrite",
			alter:   "ALTER TABLE orders ALTER COLUMN total TYPE bigint;",
			columns: []lintext.BaselineColumn{pgColumn("total", "integer", false)},
		},
		{
			name:    "a widening beside SET NOT NULL, which scans",
			alter:   "ALTER TABLE orders ALTER COLUMN note TYPE varchar(20), ALTER COLUMN note SET NOT NULL;",
			columns: []lintext.BaselineColumn{pgColumn("note", "character varying(10)", false)},
		},
		{
			name:    "a widening beside an ADD COLUMN",
			alter:   "ALTER TABLE orders ALTER COLUMN note TYPE varchar(20), ADD COLUMN extra text;",
			columns: []lintext.BaselineColumn{pgColumn("note", "character varying(10)", false)},
		},
		{
			name:    "a collation change on an indexed column rebuilds the index",
			alter:   `ALTER TABLE orders ALTER COLUMN body TYPE text COLLATE "C";`,
			columns: []lintext.BaselineColumn{pgCollated("body", "text", "")},
			indexes: []lintext.BaselineIndex{pgIndex("orders_body", "body")},
		},
		{
			name:    "a domain the comparison does not know",
			alter:   "ALTER TABLE orders ALTER COLUMN total TYPE posint;",
			columns: []lintext.BaselineColumn{pgColumn("total", "integer", false)},
		},
		{
			name:    "SET DEFAULT alone changes no type",
			alter:   "ALTER TABLE orders ALTER COLUMN total SET DEFAULT 0;",
			columns: []lintext.BaselineColumn{pgColumn("total", "integer", false)},
		},
		{
			name:  "no state",
			alter: "ALTER TABLE orders ALTER COLUMN note TYPE varchar(20);",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			analysis := analyzeInPlace(c, "postgres", test.alter, test.columns, test.indexes)
			c.Assert(inPlaceCodes(rulesOf(analysis.Findings())), qt.HasLen, 0)
		})
	}
}

// TestInPlaceRule_IsInformationalAndNamesItsInput: the finding never gates,
// and a run without the state names the rule as unmet like the cost rules.
func TestInPlaceRule_IsInformationalAndNamesItsInput(t *testing.T) {
	c := qt.New(t)
	analysis := analyzeInPlace(c, "mysql", "ALTER TABLE orders MODIFY note VARCHAR(20);",
		[]lintext.BaselineColumn{costColumn("note", "varchar(10)", "latin1", "latin1")}, nil)
	c.Assert(analysis.Findings(), qt.HasLen, 1)
	c.Assert(analysis.Findings()[0].Rule, qt.Equals, "rewrite/in-place-column-change")
	c.Assert(analysis.Findings()[0].Severity, qt.Equals, lint.SeverityInfo)

	bare := analyzeInPlace(c, "mysql", "ALTER TABLE orders MODIFY note VARCHAR(20);", nil, nil)
	c.Assert(rulesOf(bare.Findings()), qt.DeepEquals, []string{"data-dependent/alter-column-type", "locking/blocking-alter-table"})
	var unmet []string
	for _, entry := range bare.UnmetInputs() {
		unmet = append(unmet, entry.Rule)
	}
	c.Assert(unmet, qt.Contains, "rewrite/in-place-column-change")
}

func TestInPlaceRule_UsingExpression(t *testing.T) {
	for _, tt := range []struct {
		expression       string
		inPlace, warning int
	}{
		{expression: "total", inPlace: 1},
		{expression: "TOTAL", inPlace: 1},
		{expression: "total * 100", warning: 1},
		{expression: "abs(total)", warning: 1},
		{expression: "other", warning: 1},
	} {
		t.Run(tt.expression, func(t *testing.T) {
			c := qt.New(t)
			analysis := analyzePG(c, "ALTER TABLE orders ALTER COLUMN total TYPE numeric(10,2) USING "+tt.expression+";", pgColumn("total", "numeric(10,2)", false))
			c.Assert(findingsFor(analysis.Findings(), "rewrite/in-place-column-change"), qt.HasLen, tt.inPlace)
			c.Assert(findingsFor(analysis.Findings(), "data-dependent/alter-column-type"), qt.HasLen, tt.warning)
		})
	}
}

func TestPostgresChangeDependentObjects(t *testing.T) {
	for _, typ := range []string{"varchar(20)", `varchar(10) COLLATE "C"`} {
		t.Run(typ, func(t *testing.T) {
			c := qt.New(t)
			partial := pgIndex("partial_note", "total")
			partial.Partial = true
			analysis, err := lint.AnalyzeFS(c.Context(), builtintest.Runtime(), fixture(costFS("ALTER TABLE orders ALTER COLUMN note TYPE "+typ+";")), lint.Options{
				Dialect: "postgres", DirFormat: migrationfile.DirFormatAtlas, Selection: lint.VersionSelection{Versions: []int64{2}, Restricted: true},
				Baseline:            []lintext.BaselineColumn{pgColumn("note", "varchar(10)", false)},
				BaselineIndexes:     []lintext.BaselineIndex{pgIndex("lower_note", ""), partial},
				BaselineConstraints: []lintext.BaselineConstraint{{Version: 2, Table: "orders", Name: "check_note", Kind: lintext.BaselineCheck, Check: "note <> 'zz'"}},
			})
			c.Assert(err, qt.IsNil)
			c.Assert(inPlaceCodes(rulesOf(analysis.Findings())), qt.HasLen, 0)
			msg := messageOf(analysis.Findings(), "rewrite/alter-column-type")
			for _, name := range []string{"lower_note", "partial_note", "check_note"} {
				c.Assert(msg, qt.Contains, name)
			}
		})
	}
}

func TestPostgresRewriteDefaults(t *testing.T) {
	for _, tc := range []struct{ def, code string }{
		{"int GENERATED ALWAYS AS IDENTITY", "rewrite/add-identity-column"}, {"int GENERATED BY DEFAULT AS IDENTITY", "rewrite/add-identity-column"}, {"serial", "rewrite/add-identity-column"}, {"bigserial", "rewrite/add-identity-column"},
		{"int DEFAULT nextval('sq')", "rewrite/volatile-default"}, {"uuid DEFAULT pg_catalog.gen_random_uuid()", "rewrite/volatile-default"},
		{"float DEFAULT (random())", "rewrite/volatile-default"}, {"text DEFAULT md5(random()::text)", "rewrite/volatile-default"}, {"text DEFAULT timeofday()", "rewrite/volatile-default"},
		{"timestamptz DEFAULT clock_timestamp()", "rewrite/volatile-default"},
	} {
		t.Run(tc.def, func(t *testing.T) {
			c := qt.New(t)
			analysis := analyzeInPlace(c, "postgres", "ALTER TABLE orders ADD COLUMN created "+tc.def+";", nil, nil)
			c.Assert(rulesOf(analysis.Findings()), qt.Contains, tc.code)
		})
	}
}

func TestPostgresStableDefault(t *testing.T) {
	for _, def := range []string{"now()", "CURRENT_TIMESTAMP", "'random()'"} {
		t.Run(def, func(t *testing.T) {
			c := qt.New(t)
			analysis := analyzeInPlace(c, "postgres", "ALTER TABLE orders ADD COLUMN created timestamptz DEFAULT "+def+";", nil, nil)
			c.Assert(rulesOf(analysis.Findings()), qt.Not(qt.Contains), "rewrite/volatile-default")
		})
	}
}
