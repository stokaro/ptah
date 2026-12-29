package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/parser"
)

func parseDialect(c *qt.C, dialect, sql string) (*ast.StatementList, error) {
	c.Helper()
	return parser.NewParser(sql, parser.WithDialect(dialect), parser.WithSQL(builtintest.Runtime().SQL())).Parse()
}

// A bit string, a hexadecimal string in either spelling, a string with a
// character set or a national prefix, adjacent strings, and MySQL's
// double-quoted string are each one literal default, held in the form the
// catalog reports: `db read` writes the first two for bit and binary columns,
// and the MySQL family stores the others as the string they spell.
func TestParse_PrefixedLiteralDefault_HappyPath(t *testing.T) {
	rows := []struct {
		name, dialect, column string
		want                  ast.DefaultValue
	}{
		{name: "a bit string", dialect: "mysql", column: "b bit(1) DEFAULT b'1'", want: ast.DefaultValue{Expression: "b'1'"}},
		{name: "a bit string in upper case", dialect: "mysql", column: "b bit(3) DEFAULT B'101'", want: ast.DefaultValue{Expression: "b'101'"}},
		{name: "a hexadecimal string", dialect: "mariadb", column: "x varbinary(8) DEFAULT X'6A6B'", want: ast.DefaultValue{Expression: "x'6a6b'"}},
		{name: "MySQL's hexadecimal number", dialect: "mysql", column: "x varbinary(8) DEFAULT 0x61626364", want: ast.DefaultValue{Expression: "0x61626364"}},
		{name: "MySQL's bit number", dialect: "mysql", column: "b bit(3) DEFAULT 0b101", want: ast.DefaultValue{Expression: "0b101"}},
		{name: "spaced introducer", dialect: "mysql", column: "u varchar(30) DEFAULT _utf8mb4 'u'", want: ast.DefaultValue{Value: "'u'", ValueSet: true}},
		{name: "ASCII Latin1", dialect: "mysql", column: "u varchar(30) DEFAULT _latin1 'x'", want: ast.DefaultValue{Value: "'x'", ValueSet: true}},
		{name: "bit", dialect: "postgres", column: "b bit(3) DEFAULT B'101'", want: ast.DefaultValue{Expression: "B'101'"}},
		{name: "hex", dialect: "postgres", column: "b bit(4) DEFAULT X'F'", want: ast.DefaultValue{Expression: "X'F'"}},
		{name: "blob", dialect: "sqlite", column: "x blob DEFAULT X'6A'", want: ast.DefaultValue{Expression: "X'6A'"}},
		{name: "cast boolean", dialect: "postgres", column: "a boolean DEFAULT true::boolean", want: ast.DefaultValue{Expression: "true::boolean"}},
		{name: "cast number", dialect: "postgres", column: "a bigint DEFAULT 0::bigint", want: ast.DefaultValue{Expression: "0::bigint"}},
		{name: "cast signed number", dialect: "postgres", column: "a bigint DEFAULT -1::bigint", want: ast.DefaultValue{Expression: "-1::bigint"}},
		{name: "scientific", dialect: "postgres", column: "a numeric DEFAULT 1e3", want: ast.DefaultValue{Value: "1e3", ValueSet: true}},
		{name: "signed exponent", dialect: "mysql", column: "a double DEFAULT 1.5e-3", want: ast.DefaultValue{Value: "1.5e-3", ValueSet: true}},
		{name: "leading dot", dialect: "mysql", column: "a decimal(3,1) DEFAULT .5", want: ast.DefaultValue{Value: ".5", ValueSet: true}},
		{name: "a character set introducer", dialect: "mysql", column: "u varchar(30) DEFAULT _utf8mb4'u'", want: ast.DefaultValue{Value: "'u'", ValueSet: true}},
		{name: "a national string", dialect: "mariadb", column: "n varchar(30) DEFAULT N'n'", want: ast.DefaultValue{Value: "'n'", ValueSet: true}},
		{name: "adjacent strings", dialect: "mysql", column: "j varchar(30) DEFAULT 'a' 'b'", want: ast.DefaultValue{Value: "'ab'", ValueSet: true}},
		{name: "a double-quoted string", dialect: "mysql", column: `d varchar(30) DEFAULT "d'q"`, want: ast.DefaultValue{Value: "'d''q'", ValueSet: true}},
		{name: "a doubled double quote", dialect: "mysql", column: `d varchar(30) DEFAULT "a""b"`, want: ast.DefaultValue{Value: `'a"b'`, ValueSet: true}},
		{name: "an escape kept", dialect: "mysql", column: `d varchar(30) DEFAULT "a\"b" 'c\\d'`, want: ast.DefaultValue{Value: `'a\"bc\\d'`, ValueSet: true}},
		{name: "a clause after the string", dialect: "mysql", column: "k varchar(30) DEFAULT 'a' NOT NULL", want: ast.DefaultValue{Value: "'a'", ValueSet: true}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			statements, err := parseDialect(c, row.dialect, "CREATE TABLE t (id int PRIMARY KEY, "+row.column+");")

			c.Assert(err, qt.IsNil)
			c.Assert(*defaultOf(c, statements), qt.DeepEquals, row.want)
		})
	}
}

// A prefix and a string with a space between them are two tokens, and a
// character set introducer or adjacent strings outside the MySQL family are
// no literal either: the server refuses each. A bit or hexadecimal string
// outside the MySQL family is refused as well, since the other engines read
// those spellings with other types.
func TestParse_PrefixedLiteralDefault_FailurePath(t *testing.T) {
	rows := []struct {
		name, dialect, column string
	}{
		{name: "space after national prefix", dialect: "mysql", column: "u varchar(30) DEFAULT N 'u'"},
		{name: "a space after the bit prefix", dialect: "mysql", column: "b bit(1) DEFAULT b '1'"},
		{name: "an introducer on PostgreSQL", dialect: "postgres", column: "u text DEFAULT _utf8mb4'u'"},
		{name: "adjacent strings on one line on PostgreSQL", dialect: "postgres", column: "j text DEFAULT 'a' 'b'"},
		{name: "bit string on SQLite", dialect: "sqlite", column: "b blob DEFAULT B'101'"},
		{name: "separate hex prefix", dialect: "sqlite", column: "x blob DEFAULT X '6A'"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			statements, err := parseDialect(c, row.dialect, "CREATE TABLE t (id int PRIMARY KEY, "+row.column+");")

			c.Assert(err, qt.ErrorMatches, `.*expected ',' or '\)' after table element`)
			c.Assert(statements, qt.IsNil)
		})
	}
}
