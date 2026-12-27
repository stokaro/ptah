package parser_test

import (
	"context"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chast"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/parser"
	"ptah.run/internal/sqlschema"
)

// renderClickHouseSchema parses sqlText as ClickHouse and renders every
// statement back. It differs from renderClickHouse only in accepting more than
// one: a table plus the indexes declared on it.
func renderClickHouseSchema(c *qt.C, sqlText string) string {
	c.Helper()

	database, _, err := sqlschema.ReadWith(context.Background(), []byte(sqlText), platform.ClickHouse, nil,
		sqlschema.Options{Owners: clickHouseOwners()})
	c.Assert(err, qt.IsNil)

	rendered, err := builtin.GetOrderedCreateStatements(&database, platform.ClickHouse)
	c.Assert(err, qt.IsNil)
	return strings.Join(rendered, "\n") + "\n"
}

// The ClickHouse renderer writes a data-skipping index as
// `ALTER TABLE t ADD INDEX name expression TYPE type GRANULARITY n`
// (VisitIndex, engine/builtin/internal/dialects/clickhouse). The parser read
// that as an ADD COLUMN, taking the indexed expression for a type and TYPE for
// a column attribute, so Ptah refused a statement Ptah wrote
// (stokaro/ptah#1574).

func parseOneAlter(c *qt.C, sql string) *ast.AlterTableNode {
	c.Helper()

	statements, err := parser.NewParser(sql, parser.WithDialect(platform.ClickHouse), withClickHouseOwners()).Parse()
	c.Assert(err, qt.IsNil)
	c.Assert(statements.Statements, qt.HasLen, 1)
	alter, ok := statements.Statements[0].(*ast.AlterTableNode)
	c.Assert(ok, qt.IsTrue)
	c.Assert(alter.Operations, qt.HasLen, 1)
	return alter
}

func TestParserReadsAnAddedSkippingIndex(t *testing.T) {
	tests := []struct {
		name            string
		statement       string
		wantName        string
		wantExpression  string
		wantType        string
		wantGranularity uint64
	}{
		{
			name:            "guard and FIRST",
			statement:       "ALTER TABLE t ADD INDEX IF NOT EXISTS idx_b type || 'x' TYPE set(100) GRANULARITY 4 FIRST;",
			wantName:        "idx_b",
			wantExpression:  "type || 'x'",
			wantType:        "set(100)",
			wantGranularity: 4,
		},
		{
			name:           "position without granularity",
			statement:      "ALTER TABLE t ADD INDEX idx_b b TYPE minmax AFTER old_index;",
			wantName:       "idx_b",
			wantExpression: "b",
			wantType:       "minmax",
		},
		{
			name:            "a column expression",
			statement:       "ALTER TABLE t ADD INDEX idx_b b TYPE minmax GRANULARITY 1;",
			wantName:        "idx_b",
			wantExpression:  "b",
			wantType:        "minmax",
			wantGranularity: 1,
		},
		{
			// The type carries its own parameters, and the parentheses are
			// part of it. A type rebuilt from tokens loses them.
			name:            "a parameterised type",
			statement:       "ALTER TABLE t ADD INDEX idx_b b TYPE set(100) GRANULARITY 4;",
			wantName:        "idx_b",
			wantExpression:  "b",
			wantType:        "set(100)",
			wantGranularity: 4,
		},
		{
			name:            "a type with several parameters",
			statement:       "ALTER TABLE t ADD INDEX idx_b b TYPE tokenbf_v1(256, 2, 0) GRANULARITY 2;",
			wantName:        "idx_b",
			wantExpression:  "b",
			wantType:        "tokenbf_v1(256, 2, 0)",
			wantGranularity: 2,
		},
		{
			// The indexed expression is arbitrary, and a tuple is not a column
			// list: splitting it would name columns that do not exist.
			name:            "a tuple expression",
			statement:       "ALTER TABLE t ADD INDEX idx_ab (a, b) TYPE minmax GRANULARITY 1;",
			wantName:        "idx_ab",
			wantExpression:  "(a, b)",
			wantType:        "minmax",
			wantGranularity: 1,
		},
		{
			name:            "a function-call expression",
			statement:       "ALTER TABLE t ADD INDEX idx_low lower(b) TYPE bloom_filter(0.01) GRANULARITY 3;",
			wantName:        "idx_low",
			wantExpression:  "lower(b)",
			wantType:        "bloom_filter(0.01)",
			wantGranularity: 3,
		},
		{
			name:            "the largest granularity",
			statement:       "ALTER TABLE t ADD INDEX idx_b b TYPE minmax GRANULARITY 18446744073709551615;",
			wantName:        "idx_b",
			wantExpression:  "b",
			wantType:        "minmax",
			wantGranularity: 18446744073709551615,
		},
		{
			// GRANULARITY is optional; the renderer supplies ClickHouse's
			// documented default for a zero.
			name:            "no granularity",
			statement:       "ALTER TABLE t ADD INDEX idx_b b TYPE minmax;",
			wantName:        "idx_b",
			wantExpression:  "b",
			wantType:        "minmax",
			wantGranularity: 0,
		},
		{
			name:            "a column named type",
			statement:       "ALTER TABLE t ADD INDEX idx_b type TYPE set(100) GRANULARITY 4;",
			wantName:        "idx_b",
			wantExpression:  "type",
			wantType:        "set(100)",
			wantGranularity: 4,
		},
		{
			name:            "an expression that opens with a column named type",
			statement:       "ALTER TABLE t ADD INDEX idx_b type || 'x' TYPE set(100);",
			wantName:        "idx_b",
			wantExpression:  "type || 'x'",
			wantType:        "set(100)",
			wantGranularity: 0,
		},
		{
			name:            "an expression that ends with a column named type",
			statement:       "ALTER TABLE t ADD INDEX idx_b b || type TYPE set(100);",
			wantName:        "idx_b",
			wantExpression:  "b || type",
			wantType:        "set(100)",
			wantGranularity: 0,
		},
		{
			name:            "a column named type after a word operator",
			statement:       "ALTER TABLE t ADD INDEX idx_b b LIKE type TYPE set(100);",
			wantName:        "idx_b",
			wantExpression:  "b LIKE type",
			wantType:        "set(100)",
			wantGranularity: 0,
		},
		{
			name:            "IF NOT EXISTS",
			statement:       "ALTER TABLE t ADD INDEX IF NOT EXISTS idx_b b TYPE minmax GRANULARITY 1;",
			wantName:        "idx_b",
			wantExpression:  "b",
			wantType:        "minmax",
			wantGranularity: 1,
		},
		{
			name:            "FIRST",
			statement:       "ALTER TABLE t ADD INDEX idx_b b TYPE minmax FIRST;",
			wantName:        "idx_b",
			wantExpression:  "b",
			wantType:        "minmax",
			wantGranularity: 0,
		},
		{
			name:            "FIRST after a granularity",
			statement:       "ALTER TABLE t ADD INDEX IF NOT EXISTS idx_b b TYPE minmax GRANULARITY 2 FIRST;",
			wantName:        "idx_b",
			wantExpression:  "b",
			wantType:        "minmax",
			wantGranularity: 2,
		},
		{
			name:            "AFTER another index",
			statement:       "ALTER TABLE t ADD INDEX idx_b b TYPE set(3) AFTER idx_a;",
			wantName:        "idx_b",
			wantExpression:  "b",
			wantType:        "set(3)",
			wantGranularity: 0,
		},
		{
			name:            "AFTER another index after a granularity",
			statement:       "ALTER TABLE t ADD INDEX idx_b b TYPE set(3) GRANULARITY 2 AFTER `idx a`;",
			wantName:        "idx_b",
			wantExpression:  "b",
			wantType:        "set(3)",
			wantGranularity: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			alter := parseOneAlter(c, tt.statement)
			envelope, ok := alter.Operations[0].(*ast.ExtensionAlterOperation)
			c.Assert(ok, qt.IsTrue)
			operation, ok := envelope.Payload.(*chast.AddSkippingIndex)
			c.Assert(ok, qt.IsTrue)

			c.Assert(operation.Name, qt.Equals, tt.wantName)
			c.Assert(operation.Expression, qt.Equals, tt.wantExpression)
			c.Assert(operation.IndexType, qt.Equals, tt.wantType)
			c.Assert(operation.Granularity, qt.Equals, tt.wantGranularity)
		})
	}
}

func TestParserRefusesAMalformedSkippingIndex(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		wantErr   string
	}{
		{
			name:      "no expression",
			statement: "ALTER TABLE t ADD INDEX idx_b TYPE minmax GRANULARITY 1;",
			wantErr:   `.*expected an indexed expression after ADD INDEX idx_b`,
		},
		{
			name:      "malformed guard",
			statement: "ALTER TABLE t ADD INDEX IF EXISTS idx_b b TYPE minmax;",
			wantErr:   `.*expected NOT in IF NOT EXISTS after ADD INDEX.*`,
		},
		{
			name:      "missing AFTER name",
			statement: "ALTER TABLE t ADD INDEX idx_b b TYPE minmax AFTER;",
			wantErr:   `.*expected an index name after AFTER on index idx_b.*`,
		},
		{
			name:      "no TYPE",
			statement: "ALTER TABLE t ADD INDEX idx_b b GRANULARITY 1;",
			wantErr:   `.*expected TYPE after the expression of index idx_b.*`,
		},
		{
			name:      "a granularity that is not a number",
			statement: "ALTER TABLE t ADD INDEX idx_b b TYPE minmax GRANULARITY wide;",
			wantErr:   `.*GRANULARITY on index idx_b must be a positive number.*`,
		},
		{
			name:      "a zero granularity",
			statement: "ALTER TABLE t ADD INDEX idx_b b TYPE minmax GRANULARITY 0;",
			wantErr:   `.*GRANULARITY on index idx_b must be a positive number.*`,
		},
		{
			name:      "a granularity past the unsigned range",
			statement: "ALTER TABLE t ADD INDEX idx_b b TYPE minmax GRANULARITY 18446744073709551616;",
			wantErr:   `.*GRANULARITY on index idx_b must be a positive number.*`,
		},
		{
			name:      "no expression in a table's list",
			statement: "CREATE TABLE t (id UInt64, INDEX idx_b TYPE minmax) ENGINE = MergeTree ORDER BY id;",
			wantErr:   `.*expected an indexed expression after INDEX idx_b`,
		},
		{
			name:      "AFTER with no name",
			statement: "ALTER TABLE t ADD INDEX idx_b b TYPE minmax AFTER;",
			wantErr:   `.*expected an index name after AFTER on index idx_b.*`,
		},
		{
			name:      "text after the position",
			statement: "ALTER TABLE t ADD INDEX idx_b b TYPE minmax FIRST b;",
			wantErr:   `.*unexpected "b" after index idx_b`,
		},
		{
			// ClickHouse reads IF as the name of the index here, and refuses
			// the rest.
			name:      "IF NOT EXISTS in a table's list",
			statement: "CREATE TABLE t (id UInt64, INDEX IF NOT EXISTS idx_b id TYPE minmax) ENGINE = MergeTree ORDER BY id;",
			wantErr:   `.*the column list of a table takes no IF NOT EXISTS before the name of an INDEX`,
		},
		{
			name:      "a position in a table's list",
			statement: "CREATE TABLE t (id UInt64, INDEX idx_b id TYPE minmax FIRST) ENGINE = MergeTree ORDER BY id;",
			wantErr:   `.*unexpected "FIRST" after index idx_b`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			_, err := parser.NewParser(tt.statement, parser.WithDialect(platform.ClickHouse), withClickHouseOwners()).Parse()

			c.Assert(err, qt.ErrorMatches, tt.wantErr)
		})
	}
}

func TestParserStillReadsAnOrdinaryAddColumn(t *testing.T) {
	c := qt.New(t)

	// The branch is entered on the INDEX keyword alone, so an ADD COLUMN --
	// including one whose column happens to be named index-something -- must
	// still take the column path.
	alter := parseOneAlter(c, "ALTER TABLE t ADD COLUMN index_hint Int32;")
	operation, ok := alter.Operations[0].(*ast.AddColumnOperation)

	c.Assert(ok, qt.IsTrue)
	c.Assert(operation.Column.Name, qt.Equals, "index_hint")
}

func TestASkippingIndexSurvivesARoundTrip(t *testing.T) {
	// A key that names one column is written back with the name quoted; an
	// expression, a tuple among them, is written back as it is.
	tests := []struct {
		name  string
		index string
		want  string
	}{
		{name: "minmax", index: "ADD INDEX `idx_b` b TYPE minmax GRANULARITY 1;", want: "ADD INDEX `idx_b` `b` TYPE minmax GRANULARITY 1;"},
		{name: "set", index: "ADD INDEX `idx_b` b TYPE set(100) GRANULARITY 4;", want: "ADD INDEX `idx_b` `b` TYPE set(100) GRANULARITY 4;"},
		{
			name:  "bloom_filter on an expression",
			index: "ADD INDEX `idx_low` lower(b) TYPE bloom_filter(0.01) GRANULARITY 3;",
			want:  "ADD INDEX `idx_low` lower(b) TYPE bloom_filter(0.01) GRANULARITY 3;",
		},
		{name: "a tuple", index: "ADD INDEX `idx_ab` (a, b) TYPE minmax GRANULARITY 1;", want: "ADD INDEX `idx_ab` (a, b) TYPE minmax GRANULARITY 1;"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			// Rendering twice is the assertion a parse-only check cannot make:
			// the index parsed cleanly and was then dropped on the way to
			// goschema, which showed only when the schema was written back.
			source := "CREATE TABLE t (a Int32 NOT NULL, b Int32 NOT NULL) ENGINE = MergeTree ORDER BY a;\n" +
				"ALTER TABLE `t` " + tt.index + "\n"
			first := renderClickHouseSchema(c, source)
			second := renderClickHouseSchema(c, first)

			c.Assert(second, qt.Equals, first)
			c.Assert(first, qt.Contains, tt.want)
		})
	}
}

func TestParserReadsAnInlineSkippingIndex(t *testing.T) {
	tests := []struct {
		name            string
		element         string
		wantName        string
		wantExpression  string
		wantType        string
		wantGranularity uint64
	}{
		{
			name:            "column named type",
			element:         "INDEX idx_type type TYPE set(100) GRANULARITY 4",
			wantName:        "idx_type",
			wantExpression:  "type",
			wantType:        "set(100)",
			wantGranularity: 4,
		},
		{
			name:            "a column expression",
			element:         "INDEX idx_b b TYPE minmax GRANULARITY 1",
			wantName:        "idx_b",
			wantExpression:  "b",
			wantType:        "minmax",
			wantGranularity: 1,
		},
		{
			name:            "a parameterised type",
			element:         "INDEX idx_b b TYPE set(100) GRANULARITY 4",
			wantName:        "idx_b",
			wantExpression:  "b",
			wantType:        "set(100)",
			wantGranularity: 4,
		},
		{
			name:            "a tuple expression",
			element:         "INDEX idx_ab (a, b) TYPE minmax GRANULARITY 1",
			wantName:        "idx_ab",
			wantExpression:  "(a, b)",
			wantType:        "minmax",
			wantGranularity: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			// This is the form a live server's SHOW CREATE TABLE returns.
			table := parseOneClickHouseTable(c,
				"CREATE TABLE t (a Int32 NOT NULL, b Int32 NOT NULL, type String, "+tt.element+
					") ENGINE = MergeTree ORDER BY a;")

			c.Assert(table.Indexes, qt.HasLen, 1)
			c.Assert(table.Indexes[0].Name, qt.Equals, tt.wantName)
			c.Assert(table.Indexes[0].Columns, qt.DeepEquals, []string{tt.wantExpression})
			// The settings are the ClickHouse owner's declaration, not the
			// common index type.
			c.Assert(table.Indexes[0].Type, qt.Equals, "")
			c.Assert(table.Indexes[0].Facets.TargetScope(chschema.IndexKind), qt.DeepEquals, []string{"clickhouse"})
			settings, found, err := schemaext.FacetAs[*chschema.DesiredIndex](table.Indexes[0].Facets, chschema.IndexKind)
			c.Assert(err, qt.IsNil)
			c.Assert(found, qt.IsTrue)
			c.Assert(settings, qt.DeepEquals, (&chschema.ObservedIndex{IndexType: tt.wantType, Granularity: tt.wantGranularity}).Desired())
		})
	}
}

func TestAnInlineSkippingIndexSurvivesARoundTrip(t *testing.T) {
	c := qt.New(t)

	// The renderer writes every skipping index as an ALTER, so the inline form
	// comes back in the other spelling -- the same index, and stable from the
	// first render onwards. The granularity is the discriminator: dropped
	// anywhere along the way, the renderer substitutes 1 and the assertion
	// reads a plausible number that nobody asked for.
	first := renderClickHouseSchema(c,
		"CREATE TABLE t (a Int32 NOT NULL, b Int32 NOT NULL, INDEX idx_b b TYPE set(100) GRANULARITY 4)"+
			" ENGINE = MergeTree ORDER BY a;")
	second := renderClickHouseSchema(c, first)

	c.Assert(second, qt.Equals, first)
	c.Assert(first, qt.Contains, "ADD INDEX `idx_b` `b` TYPE set(100) GRANULARITY 4;")
}

// TestAnInlineIndexOnAnotherDialectIsNotASkippingIndex keeps this file's
// invariant: the ClickHouse reading of `INDEX` is reached by dialect and must
// not capture MySQL, which spells a table-level index the same way and means
// something else.
//
// MySQL produces an ordinary non-unique index here (stokaro/ptah#2713). A
// parser that turns a plain KEY or INDEX into an ast.UniqueConstraint asserts a
// uniqueness guarantee the declaration never made. The discriminator this test
// exists for is separate and asserted below: a ClickHouse skipping index
// carries a TYPE and a GRANULARITY, and this one carries neither.
func TestAnInlineIndexOnAnotherDialectIsNotASkippingIndex(t *testing.T) {
	c := qt.New(t)

	statements, err := parser.NewParser(
		"CREATE TABLE t (a INT NOT NULL, b INT NOT NULL, INDEX idx_b (b)) ENGINE = InnoDB;",
		parser.WithDialect(platform.MySQL),
	).Parse()
	c.Assert(err, qt.IsNil)
	table, ok := statements.Statements[0].(*ast.CreateTableNode)
	c.Assert(ok, qt.IsTrue)

	c.Assert(table.Constraints, qt.HasLen, 0)
	c.Assert(table.Indexes, qt.HasLen, 1)
	c.Assert(table.Indexes[0].Name, qt.Equals, "idx_b")
	c.Assert(table.Indexes[0].Columns, qt.DeepEquals, []string{"b"})
	c.Assert(table.Indexes[0].Unique, qt.IsFalse)
	// The two readings differ here, which is what this test is for.
	c.Assert(table.Indexes[0].Type, qt.Equals, "")
	c.Assert(table.Indexes[0].Facets.IsZero(), qt.IsTrue)
}

func parseOneClickHouseTable(c *qt.C, sql string) *ast.CreateTableNode {
	c.Helper()

	statements, err := parser.NewParser(sql, parser.WithDialect(platform.ClickHouse), withClickHouseOwners()).Parse()
	c.Assert(err, qt.IsNil)
	c.Assert(statements.Statements, qt.HasLen, 1)
	table, ok := statements.Statements[0].(*ast.CreateTableNode)
	c.Assert(ok, qt.IsTrue)
	return table
}
