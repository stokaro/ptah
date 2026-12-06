package mysqlroutine_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/mysqlroutine"
)

// TestParameterName_HappyPath pins which names a CREATE statement takes bare
// and which it takes only between backquotes. The quoted rows are names
// information_schema.PARAMETERS reports as their value, and each one written
// back bare is Error 1064 on MySQL 26.10 or MariaDB 12.3: a backquote, a
// space, a leading digit, and a reserved word in any case.
func TestParameterName_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{name: "a plain name", in: "tenant_id", want: "tenant_id"},
		{name: "a dollar sign and a digit", in: "p$1", want: "p$1"},
		{name: "a letter outside ASCII", in: "prix_é", want: "prix_é"},
		{name: "a word that is not reserved", in: "comment", want: "comment"},
		{name: "a backquote", in: "p`q", want: "`p``q`"},
		{name: "a space", in: "a b", want: "`a b`"},
		{name: "a leading digit", in: "1p", want: "`1p`"},
		{name: "a reserved word", in: "select", want: "`select`"},
		{name: "a reserved word in upper case", in: "ORDER", want: "`ORDER`"},
		{name: "a word MariaDB reserves", in: "returning", want: "`returning`"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(mysqlroutine.ParameterName(test.in), qt.Equals, test.want)
		})
	}
}

// TestNormalizeParameterList_ReadsANameWrittenEitherWay pins that the
// comparison reads a parameter's name by its value: a declaration may quote a
// name the reader writes bare, or the other way round, and a procedure's mode
// stays in front of the name.
func TestNormalizeParameterList_ReadsANameWrittenEitherWay(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{name: "a needless quote", in: "`a` INT", want: "a int"},
		{name: "a needed quote", in: "`p``q` int, `select` int", want: "`p``q` int, `select` int"},
		{name: "a mode before a quoted name", in: "OUT `order` int", want: "OUT `order` int"},
		{name: "a mode before a bare name", in: "INOUT x INTEGER", want: "INOUT x int"},
		{name: "a type naming its character set", in: "x VARCHAR(5) CHARACTER SET latin1", want: "x varchar(5) charset latin1"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(mysqlroutine.NormalizeParameterList(test.in), qt.Equals, test.want)
		})
	}
}

// TestCharacterSetClause_HappyPath pins the clause a routine's string type
// needs to be created again with the character set and collation the server
// reports for it. The rows are the cells measured on MySQL 26.10 and MariaDB
// 12.3: a type that takes the database's character set and collation needs
// none, a character set named alone takes its default collation, and a
// collation is written with its character set, since MySQL refuses COLLATE
// alone in a routine with Error 1235.
func TestCharacterSetClause_HappyPath(t *testing.T) {
	database := mysqlroutine.Collation{Charset: "utf8mb4", Collation: "utf8mb4_0900_ai_ci"}
	tests := []struct {
		name           string
		stored         mysqlroutine.Collation
		charsetDefault string
		want           string
	}{
		{name: "no character set", stored: mysqlroutine.Collation{}, want: ""},
		{name: "the binary character set", stored: mysqlroutine.Collation{Charset: "binary", Collation: "binary"}, want: ""},
		{
			name:   "the database's",
			stored: mysqlroutine.Collation{Charset: "UTF8MB4", Collation: "utf8mb4_0900_ai_ci"}, want: "",
		},
		{
			name: "another character set at its default", stored: mysqlroutine.Collation{Charset: "latin1", Collation: "latin1_swedish_ci"},
			charsetDefault: "latin1_swedish_ci", want: " charset latin1",
		},
		{
			name: "another character set at another collation", stored: mysqlroutine.Collation{Charset: "latin1", Collation: "latin1_bin"},
			charsetDefault: "latin1_swedish_ci", want: " charset latin1 collate latin1_bin",
		},
		{
			name: "the database's character set at another collation", stored: mysqlroutine.Collation{Charset: "utf8mb4", Collation: "utf8mb4_bin"},
			charsetDefault: "utf8mb4_0900_ai_ci", want: " charset utf8mb4 collate utf8mb4_bin",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(mysqlroutine.CharacterSetClause(test.stored, database, test.charsetDefault), qt.Equals, test.want)
		})
	}
}
