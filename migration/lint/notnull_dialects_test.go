package lint_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/lintext"
	"ptah.run/migration/lint"
)

func pg303Codes(codes []string) []string {
	var kept []string
	for _, code := range codes {
		if code == "locking/set-not-null" {
			kept = append(kept, code)
		}
	}
	return kept
}

// TestSetNotNullRule_NamesEachEngineItWasMeasuredOn pins locking/set-not-null to the three
// engines that take the SET NOT NULL spelling, with the consequence each was
// measured to have. Every other PG rule still names postgres alone.
func TestSetNotNullRule_NamesEachEngineItWasMeasuredOn(t *testing.T) {
	tests := []struct {
		dialect string
		want    string
	}{
		{dialect: "postgres", want: "scans the whole table under an ACCESS EXCLUSIVE lock"},
		{dialect: "cockroachdb", want: "validates every existing row in a schema-change job, and a row holding NULL fails it (validation of column NOT NULL failed on row, SQLSTATE 23502)"},
		{dialect: "yugabytedb", want: "checks every existing row, and a row holding NULL aborts it (column contains null values)"},
		{dialect: "", want: "scans the whole table under an ACCESS EXCLUSIVE lock"},
	}

	for _, test := range tests {
		t.Run("dialect "+test.dialect, func(t *testing.T) {
			c := qt.New(t)
			analysis := analyzeNotNull(c, test.dialect, "ALTER TABLE orders ALTER COLUMN total SET NOT NULL;")
			c.Assert(pg303Codes(rulesOf(analysis.Findings())), qt.DeepEquals, []string{"locking/set-not-null"})
			c.Assert(messageOf(analysis.Findings(), "locking/set-not-null"), qt.Contains, test.want)
		})
	}
}

// TestSetNotNullRule_StaysOffTheOtherEngines: the spelling belongs to rewrite/set-not-null
// on SQLite and means nothing on the MySQL family and SQL Server.
func TestSetNotNullRule_StaysOffTheOtherEngines(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql", "mariadb", "sqlserver", "clickhouse"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			analysis := analyzeNotNull(c, dialect, "ALTER TABLE orders ALTER COLUMN total SET NOT NULL;")
			c.Assert(pg303Codes(rulesOf(analysis.Findings())), qt.HasLen, 0)
		})
	}
}

// TestSetNotNullRule_StillAnswersTheStatementDirective: the finding keeps
// its statement context, so a directive above the statement silences it.
func TestSetNotNullRule_StillAnswersTheStatementDirective(t *testing.T) {
	c := qt.New(t)
	analysis := analyzeNotNull(c, "cockroachdb", "-- ptah:nolint locking/set-not-null\nALTER TABLE orders ALTER COLUMN total SET NOT NULL;")
	c.Assert(pg303Codes(rulesOf(analysis.Findings())), qt.HasLen, 0)
}

// TestNullableMadeNotNullRule_ReadsClickHouseNullabilityFromTheType pins
// data-dependent/set-not-null on ClickHouse, where a MODIFY COLUMN to a type that is not Nullable
// is the NOT NULL, and the failure is the measured broken mutation.
func TestNullableMadeNotNullRule_ReadsClickHouseNullabilityFromTheType(t *testing.T) {
	c := qt.New(t)
	analysis := analyzeNotNull(c, "clickhouse", "ALTER TABLE orders MODIFY COLUMN total Int32;", notNullColumn("total", "Nullable(Int32)", false))
	c.Assert(rulesOf(analysis.Findings()), qt.Contains, "data-dependent/set-not-null")
	message := messageOf(analysis.Findings(), "data-dependent/set-not-null")
	c.Assert(message, qt.Contains, "MODIFY COLUMN orders.total makes a nullable column NOT NULL")
	c.Assert(message, qt.Contains, "mutation that fails on the first NULL (CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN)")
	c.Assert(message, qt.Contains, "every read of the table fails with the same error until the mutation is killed")
	c.Assert(analysis.UnmetInputs(), qt.HasLen, 0)
}

// TestNullableMadeNotNullRule_StaysQuietOnClickHouseWhereNothingBecomesNotNull
// pins the quiet ClickHouse shapes: a column that is not Nullable already,
// a MODIFY to a Nullable type, a type the parser cannot read, and the same
// text on an engine whose NOT NULL is a keyword.
func TestNullableMadeNotNullRule_StaysQuietOnClickHouseWhereNothingBecomesNotNull(t *testing.T) {
	tests := []struct {
		name      string
		dialect   string
		migration string
		column    lintext.BaselineColumn
	}{
		{
			name:      "already non-Nullable",
			dialect:   "clickhouse",
			migration: "ALTER TABLE orders MODIFY COLUMN total Int64;",
			column:    notNullColumn("total", "Int32", true),
		},
		{
			name:      "modified to a Nullable type",
			dialect:   "clickhouse",
			migration: "ALTER TABLE orders MODIFY COLUMN total Nullable(Int64);",
			column:    notNullColumn("total", "Nullable(Int32)", false),
		},
		{
			name:      "the nested element still admits NULL",
			dialect:   "clickhouse",
			migration: "ALTER TABLE orders MODIFY COLUMN total LowCardinality(Nullable(String));",
			column:    notNullColumn("total", "Nullable(String)", false),
		},
		{
			name:      "the ClickHouse spelling on MySQL says nothing about NOT NULL",
			dialect:   "mysql",
			migration: "ALTER TABLE orders MODIFY COLUMN total INT;",
			column:    notNullColumn("total", "int", false),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			analysis := analyzeNotNull(c, test.dialect, test.migration, test.column)
			c.Assert(rulesOf(analysis.Findings()), qt.Not(qt.Contains), "data-dependent/set-not-null")
		})
	}
}

// TestNullableMadeNotNullRule_NamesItsInputOnClickHouse: without the state
// the rule cannot tell Nullable from not, and says so.
func TestNullableMadeNotNullRule_NamesItsInputOnClickHouse(t *testing.T) {
	c := qt.New(t)
	analysis := analyzeNotNull(c, "clickhouse", "ALTER TABLE orders MODIFY COLUMN total Int32;")
	c.Assert(rulesOf(analysis.Findings()), qt.Not(qt.Contains), "data-dependent/set-not-null")
	var unmet []string
	for _, entry := range analysis.UnmetInputs() {
		unmet = append(unmet, entry.Rule)
	}
	c.Assert(unmet, qt.Contains, "data-dependent/set-not-null")
	c.Assert(analysis.BaselineVersions(), qt.DeepEquals, []int64{2})
}

// TestSetNotNullRule_NamesTheColumnsItSets pins the subjects of
// locking/set-not-null: each column the statement sets NOT NULL, on its
// table. The compatibility surface's strict policy prints the community
// binary's MF104 sentence from them.
func TestSetNotNullRule_NamesTheColumnsItSets(t *testing.T) {
	c := qt.New(t)

	analysis := analyzeNotNull(c, "postgres", "ALTER TABLE orders ALTER COLUMN total SET NOT NULL, ALTER note SET NOT NULL;")

	c.Assert(pg303Codes(rulesOf(analysis.Findings())), qt.DeepEquals, []string{"locking/set-not-null"})
	c.Assert(analysis.Findings()[0].Context.Subjects, qt.DeepEquals, []lint.Subject{
		{Kind: lint.SubjectColumn, Name: "total", Parent: "orders"},
		{Kind: lint.SubjectColumn, Name: "note", Parent: "orders"},
	})
}

func TestClickHouseModifyColumnTypes(t *testing.T) {
	for _, tt := range []struct {
		clause           string
		typeChange, loss int
	}{
		{clause: "SETTING index_granularity = 4096"},
		{clause: "TTL d + INTERVAL 1 DAY"},
		{clause: "ORDER BY (a,b)"},
		{clause: "COLUMN total REMOVE DEFAULT"},
		{clause: "COLUMN total REMOVE TTL"},
		{clause: "COLUMN total COMMENT 'x'"},
		{clause: "COLUMN total CODEC(ZSTD)"},
		{clause: "COLUMN total DEFAULT 1"},
		{clause: "COLUMN total Int64", typeChange: 1, loss: 1},
		{clause: "COLUMN total LowCardinality(String)", typeChange: 1, loss: 1},
		{clause: "COLUMN total Enum8('a' = 1)", typeChange: 1, loss: 1},
		{clause: "COLUMN total DateTime64(3, 'UTC')", typeChange: 1, loss: 1},
		{clause: "COLUMN total DateTime('UTC')", typeChange: 1, loss: 1},
		{clause: "COLUMN total Nullable(Int64)", typeChange: 1},
		{clause: "COLUMN total LowCardinality(Nullable(String))", typeChange: 1},
	} {
		t.Run(tt.clause, func(t *testing.T) {
			c := qt.New(t)
			analysis := analyzeNotNull(c, "clickhouse", "ALTER TABLE orders MODIFY "+tt.clause+";", notNullColumn("total", "Nullable(Int32)", false))
			c.Assert(findingsFor(analysis.Findings(), "data-dependent/alter-column-type"), qt.HasLen, tt.typeChange)
			c.Assert(findingsFor(analysis.Findings(), "data-dependent/set-not-null"), qt.HasLen, tt.loss)
		})
	}
}

func TestMemberListDoubleQuotes(t *testing.T) {
	for _, tt := range []struct {
		dialect, initial, replacement, rule string
	}{
		{dialect: "mysql", initial: "enum('new','paid','shipped')", replacement: `ENUM("new","paid")`, rule: "rewrite/remove-enum-value"},
		{dialect: "mysql", initial: "enum('new','paid','shipped')", replacement: `ENUM("paid","new","shipped")`, rule: "rewrite/reorder-enum-values"},
		{dialect: "mysql", initial: "enum('new','paid')", replacement: `ENUM("new","paid") NOT NULL`, rule: "data-dependent/set-not-null"},
		{dialect: "mariadb", initial: "set('a','b','c')", replacement: `SET("a","b")`, rule: "rewrite/remove-set-member"},
	} {
		t.Run(tt.rule, func(t *testing.T) {
			c := qt.New(t)
			analysis := analyzeNotNull(c, tt.dialect, "ALTER TABLE orders MODIFY total "+tt.replacement+";", notNullColumn("total", tt.initial, false))
			c.Assert(rulesOf(analysis.Findings()), qt.Contains, tt.rule)
		})
	}
}

func TestModifyColumnAttributes(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want int
	}{
		{"MODIFY (total NOT NULL)", 1},
		{"MODIFY total NUMBER(9,2) NOT NULL", 1},
		{"MODIFY (id NUMBER(10), total CONSTRAINT nn NOT NULL)", 1},
		{"MODIFY (id NOT NULL, total NUMBER)", 0},
		{"MODIFY (total CHECK(total IS NOT NULL))", 0},
		{"MODIFY (total NULL)", 0},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			c := qt.New(t)
			analysis := analyzeNotNull(c, "oracle", "ALTER TABLE orders "+tc.sql+";", notNullColumn("total", "NUMBER", false), notNullColumn("id", "NUMBER", true))
			c.Assert(findingsFor(analysis.Findings(), "data-dependent/set-not-null"), qt.HasLen, tc.want)
		})
	}
}

func TestModifyColumnNeedsTheOracleBaseline(t *testing.T) {
	c := qt.New(t)
	analysis := analyzeNotNull(c, "oracle", "ALTER TABLE orders MODIFY (total NOT NULL);")
	c.Assert(analysis.UnmetInputs(), qt.IsNotNil)
	c.Assert(rulesOf(analysis.Findings()), qt.Not(qt.Contains), "data-dependent/set-not-null")
}
