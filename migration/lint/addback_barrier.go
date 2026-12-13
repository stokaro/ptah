package lint

import (
	"strings"

	"ptah.run/internal/lintkit"
)

// movesPartitionsOrParents reports an ALTER TABLE w with a clause that
// attaches or detaches a partition, or adds or removes a parent. Measured on
// PostgreSQL 17: `ALTER TABLE pt DETACH PARTITION pt_p1` between a primary
// key's drop and its add-back leaves pt_p1 without the key, and NO INHERIT
// leaves a child without a CHECK its parent adds back.
func movesPartitionsOrParents(w []string) bool {
	return lintkit.AnyAlterClause(w, func(clause []string) bool {
		return lintkit.HasWordPrefix(clause, "ATTACH", "PARTITION") || lintkit.HasWordPrefix(clause, "DETACH", "PARTITION") ||
			lintkit.HasWordPrefix(clause, "INHERIT") || lintkit.HasWordPrefix(clause, "NO", "INHERIT")
	})
}

// callsUnknownFunction reports a word of w that calls a function this file
// does not know to compute a value and do nothing else: a name followed by an
// opening parenthesis that is not syntax, a type with its modifiers, an object
// a column list follows, or a built-in of pureFunctions. A function the list
// does not know may run any statement: `UPDATE t SET n = n WHERE
// set_config('search_path', 's1', true) IS NOT NULL` moves where a later bare
// name resolves, measured on PostgreSQL 17. A name qualified by a schema is
// such a function whatever it is called, since the schema may hold a function
// of a built-in's name. A word the list misreads as a call only keeps a drop
// reported.
func callsUnknownFunction(w []string) bool {
	for i := 1; i < len(w); i++ {
		if w[i] != "(" || !callableWord(w[i-1]) {
			continue
		}
		start := i - 1
		for start >= 2 && w[start-1] == "." && callableWord(w[start-2]) {
			start -= 2
		}
		switch {
		case start > 0 && namesObjectBeforeList(w, start-1):
		case start < i-1:
			return true
		case parenthesizedSyntax[w[i-1]] || pureFunctions[w[i-1]]:
		default:
			return true
		}
	}
	return false
}

// callableWord reports a word that may name a function: a bare word, which
// the lexer uppercases, or a quoted identifier.
func callableWord(word string) bool {
	switch {
	case word == "":
		return false
	case word[0] == '"' || word[0] == '[' || word[0] == '`':
		return true
	}
	return strings.IndexFunc(word, func(r rune) bool {
		return (r < 'A' || r > 'Z') && (r < '0' || r > '9') && r != '_' && r != '$' && r < 0x80
	}) < 0 && (word[0] < '0' || word[0] > '9')
}

// namesObjectBeforeList reports whether the word of w at at is one after
// which a name is a table, an index or an index method that a parenthesized
// list follows, not a call: `REFERENCES u (id)`, `INDEX i (n)`, and in a
// CREATE INDEX `ON t (n)` and `USING btree (n)`, or `EXCLUDE USING gist (c
// WITH &&)`. ON and USING name an object only there: elsewhere a call may
// follow either, as in `ALTER COLUMN n TYPE text USING f(n)` or a FROM item
// `JOIN u ON f(u.n)`, and JOIN, USING and INTO lead a function in FROM.
func namesObjectBeforeList(w []string, at int) bool {
	switch w[at] {
	case "REFERENCES", "INDEX", "KEY", "TABLE", "CONSTRAINT":
		return true
	case "ON":
		return createsIndex(w)
	case "USING":
		return createsIndex(w) || at > 0 && w[at-1] == "EXCLUDE"
	}
	return false
}

// parenthesizedSyntax holds the keywords a parenthesis follows and the types
// whose modifiers it holds.
var parenthesizedSyntax = map[string]bool{
	"ALL": true, "AND": true, "ANY": true, "ARRAY": true, "AS": true, "BETWEEN": true, "BY": true, "CHECK": true,
	"CONFLICT": true, "CUBE": true, "DEFAULT": true, "DISTINCT": true, "ELSE": true, "EXCEPT": true, "EXISTS": true,
	"FILTER": true, "FOR": true, "FROM": true, "GROUP": true, "GROUPING": true, "HAVING": true, "IDENTITY": true,
	"IN": true, "INCLUDE": true, "INSERT": true, "INTERSECT": true, "IS": true, "KEY": true, "LATERAL": true,
	"LIKE": true, "LIST": true, "HASH": true, "MODULUS": true, "NOT": true, "OF": true, "ON": true, "OR": true,
	"OVER": true, "PARTITION": true, "RANGE": true, "RETURNING": true, "ROLLUP": true, "ROW": true, "SELECT": true,
	"SET": true, "SETS": true, "SOME": true, "THEN": true, "TO": true, "TOP": true, "UNION": true, "UNIQUE": true,
	"USING": true, "VALUES": true, "WHEN": true, "WHERE": true, "WITH": true, "WITHIN": true,
	"BIGINT": true, "BINARY": true, "BIT": true, "CHAR": true, "CHARACTER": true, "DATETIME": true, "DATETIME2": true,
	"DATETIME64": true, "DATETIMEOFFSET": true, "DEC": true, "DECIMAL": true, "DOUBLE": true, "ENUM": true,
	"FIXEDSTRING": true, "FLOAT": true, "INT": true, "INTEGER": true, "INTERVAL": true, "LOWCARDINALITY": true,
	"MEDIUMINT": true, "NCHAR": true, "NULLABLE": true, "NUMERIC": true, "NVARCHAR": true, "REAL": true,
	"SMALLINT": true, "TIME": true, "TIMESTAMP": true, "TIMESTAMPTZ": true, "TIMETZ": true, "TINYINT": true,
	"VARBINARY": true, "VARBIT": true, "VARCHAR": true, "VARYING": true, "VECTOR": true,
}

// pureFunctions holds built-ins that compute a value from their arguments,
// the clock or a random source, and change neither the session nor any
// table.
var pureFunctions = map[string]bool{
	"ABS": true, "AVG": true, "BTRIM": true, "CAST": true, "CEIL": true, "CEILING": true, "CHARINDEX": true,
	"CHAR_LENGTH": true, "CHARACTER_LENGTH": true, "COALESCE": true, "CONCAT": true, "CONCAT_WS": true,
	"CONVERT": true, "COUNT": true, "DATALENGTH": true, "DATE_PART": true, "DATE_TRUNC": true, "DATEADD": true,
	"DATEDIFF": true, "DATEPART": true, "EXTRACT": true, "FLOOR": true, "GEN_RANDOM_UUID": true, "GETDATE": true,
	"GETUTCDATE": true, "GREATEST": true, "IFNULL": true, "IIF": true, "ISNULL": true, "LEAST": true, "LEFT": true,
	"LEN": true, "LENGTH": true, "LOWER": true, "LPAD": true, "LTRIM": true, "MAX": true, "MD5": true, "MIN": true,
	"MOD": true, "NEWID": true, "NOW": true, "NULLIF": true, "OCTET_LENGTH": true, "POSITION": true, "POWER": true,
	"REPLACE": true, "REVERSE": true, "RIGHT": true, "ROUND": true, "RPAD": true, "RTRIM": true, "SIGN": true,
	"SPLIT_PART": true, "SQRT": true, "STRPOS": true, "SUBSTR": true, "SUBSTRING": true, "SUM": true,
	"SYSDATETIME": true, "SYSUTCDATETIME": true, "TO_CHAR": true, "TO_DATE": true, "TO_NUMBER": true,
	"TO_TIMESTAMP": true, "TRIM": true, "TRUNC": true, "TRY_CAST": true, "TRY_CONVERT": true, "UPPER": true,
}
