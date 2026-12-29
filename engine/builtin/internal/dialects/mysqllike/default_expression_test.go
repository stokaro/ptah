package mysqllike_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform/capability"
	"ptah.run/engine/builtin/internal/dialects/internal/bufwriter"
	"ptah.run/engine/builtin/internal/dialects/mysqllike"
)

// An expression default is written in parentheses, which MySQL requires around
// one: `DEFAULT 1 + 2` is ERROR 1064 and `DEFAULT now()` on a varchar ERROR
// 1067. What the server takes bare is written bare, so the catalog reports a
// literal as a literal and a current-time default as it did.
func TestVisitNode_CreateTableEnclosesAnExpressionDefault(t *testing.T) {
	tests := []struct {
		name, columnType, expression string
		want                         string
	}{
		{name: "an operation", columnType: "VARCHAR(30)", expression: "1 + 2", want: "`c` VARCHAR(30) DEFAULT (1 + 2)"},
		{name: "a call on a string column", columnType: "VARCHAR(30)", expression: "now()", want: "`c` VARCHAR(30) DEFAULT (now())"},
		{name: "a call", columnType: "VARCHAR(36)", expression: "uuid()", want: "`c` VARCHAR(36) DEFAULT (uuid())"},
		{name: "two groups", columnType: "INT", expression: "(1) + (2)", want: "`c` INT DEFAULT ((1) + (2))"},
		{name: "an enclosed expression", columnType: "VARCHAR(30)", expression: "(1 + 2)", want: "`c` VARCHAR(30) DEFAULT (1 + 2)"},
		{name: "a current-time function on a timestamp", columnType: "TIMESTAMP", expression: "CURRENT_TIMESTAMP", want: "`c` TIMESTAMP DEFAULT CURRENT_TIMESTAMP"},
		{name: "a call to now on a datetime", columnType: "DATETIME", expression: "NOW()", want: "`c` DATETIME DEFAULT NOW()"},
		{
			name: "a current time with ON UPDATE", columnType: "DATETIME", expression: "current_timestamp  on update NOW()",
			want: "`c` DATETIME DEFAULT current_timestamp  on update NOW()",
		},
		{
			name: "a precision with ON UPDATE", columnType: "TIMESTAMP(3)", expression: "CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3)",
			want: "`c` TIMESTAMP(3) DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3)",
		},
		{name: "a date function", columnType: "DATE", expression: "CURRENT_DATE", want: "`c` DATE DEFAULT (CURRENT_DATE)"},
		{name: "arithmetic around a timestamp call", columnType: "TIMESTAMP", expression: "NOW() + (1 - 1)",
			want: "`c` TIMESTAMP DEFAULT (NOW() + (1 - 1))"},
		{name: "a time function", columnType: "TIME", expression: "CURRENT_TIME", want: "`c` TIME DEFAULT (CURRENT_TIME)"},
		{name: "a timestamp function on a year", columnType: "YEAR", expression: "CURRENT_TIMESTAMP", want: "`c` YEAR DEFAULT (CURRENT_TIMESTAMP)"},
		{name: "a number", columnType: "INT", expression: "-1", want: "`c` INT DEFAULT -1"},
		{name: "a boolean", columnType: "BOOLEAN", expression: "true", want: "`c` BOOLEAN DEFAULT true"},
		{name: "a quoted string", columnType: "VARCHAR(30)", expression: "'x'", want: "`c` VARCHAR(30) DEFAULT 'x'"},
		{name: "NULL", columnType: "VARCHAR(30)", expression: "NULL", want: "`c` VARCHAR(30) DEFAULT NULL"},
		{name: "a bit string", columnType: "BIT(3)", expression: "b'101'", want: "`c` BIT(3) DEFAULT b'101'"},
		{name: "a hexadecimal string", columnType: "VARBINARY(8)", expression: "x'6a6b'", want: "`c` VARBINARY(8) DEFAULT x'6a6b'"},
		{name: "a hexadecimal number", columnType: "INT", expression: "0x1f", want: "`c` INT DEFAULT 0x1f"},
		{name: "a bit number", columnType: "BIT(3)", expression: "0b110", want: "`c` BIT(3) DEFAULT 0b110"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			column := ast.NewColumn("c", test.columnType)
			column.SetDefaultExpression(test.expression)

			got := renderNode(c, &ast.CreateTableNode{Name: "notes", Columns: []*ast.ColumnNode{column}})

			c.Assert(got, qt.Contains, test.want)
		})
	}
}

// MariaDB refuses the words of a UUID and of an address without quotes (ERROR
// 1064), and takes a call as an expression. A value already in quotes keeps them.
func TestVisitNode_CreateTableQuotesAMariaDBValue(t *testing.T) {
	tests := []struct {
		name, columnType, value string
		want                    string
	}{
		{name: "a UUID", columnType: "UUID", value: "d290f1ee-6c54-4b01-90e6-d701748f0851",
			want: "`c` UUID DEFAULT 'd290f1ee-6c54-4b01-90e6-d701748f0851'"},
		{name: "a UUID in quotes", columnType: "uuid", value: "'d290f1ee-6c54-4b01-90e6-d701748f0851'",
			want: "`c` uuid DEFAULT 'd290f1ee-6c54-4b01-90e6-d701748f0851'"},
		{name: "a call for a UUID", columnType: "uuid", value: "uuid()", want: "`c` uuid DEFAULT uuid()"},
		{name: "an IPv4 address", columnType: "INET4", value: "127.0.0.1", want: "`c` INET4 DEFAULT '127.0.0.1'"},
		{name: "a time name in an enum", columnType: "enum('now','at_time')", value: "now", want: "`c` enum('now','at_time') DEFAULT 'now'"},
		{name: "a date name in a set", columnType: "set ('now','update')", value: "now", want: "`c` set ('now','update') DEFAULT 'now'"},
		{name: "a number", columnType: "INT", value: "42", want: "`c` INT DEFAULT 42"},
		{name: "a boolean", columnType: "BOOLEAN", value: "TRUE", want: "`c` BOOLEAN DEFAULT 1"},
		{name: "a bit string", columnType: "BIT(2)", value: "b'10'", want: "`c` BIT(2) DEFAULT b'10'"},
		{name: "a hexadecimal value", columnType: "INT", value: "X'FF'", want: "`c` INT DEFAULT X'FF'"},
		{name: "an IPv6 address", columnType: "INET6", value: "::1", want: "`c` INET6 DEFAULT '::1'"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			column := ast.NewColumn("c", test.columnType)
			column.Default = &ast.DefaultValue{Value: test.value, ValueSet: true}

			renderer := mysqllike.NewWithCapabilities("mariadb", &bufwriter.Writer{}, capability.ForDialect("mariadb"))
			c.Assert(renderer.VisitNode(&ast.CreateTableNode{Name: "notes", Columns: []*ast.ColumnNode{column}}), qt.IsNil)

			c.Assert(renderer.GetOutput(), qt.Contains, test.want+"\n")
		})
	}
}

// The column an ALTER rewrites takes the same parentheses: a plan that changes
// a literal default to the expression writes MODIFY COLUMN.
func TestVisitNode_ModifyColumnEnclosesAnExpressionDefault(t *testing.T) {
	c := qt.New(t)
	column := ast.NewColumn("c", "VARCHAR(30)")
	column.SetDefaultExpression("1 + 2")

	got := renderNode(c, &ast.AlterTableNode{
		Name:       "notes",
		Operations: []ast.AlterOperation{&ast.ModifyColumnOperation{Column: column}},
	})

	c.Assert(got, qt.Contains, "MODIFY COLUMN `c` VARCHAR(30) DEFAULT (1 + 2);")
}

func renderNode(c *qt.C, node ast.Node) string {
	c.Helper()
	writer := &bufwriter.Writer{}
	renderer := mysqllike.NewWithCapabilities("mysql", writer, capability.ForDialect("mysql"))

	c.Assert(renderer.VisitNode(node), qt.IsNil)

	return renderer.GetOutput()
}
