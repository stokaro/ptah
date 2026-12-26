package lintkit

import "strings"

// CallsUnknownFunction reports a word of w that calls a function this file
// does not know to compute a value and do nothing else: a name followed by an
// opening parenthesis that is not syntax, a type with its modifiers, an object
// a column list follows, or a built-in of pureFunctions. A function the list
// does not know may run any statement: `UPDATE t SET n = n WHERE
// set_config('search_path', 's1', true) IS NOT NULL` moves where a later bare
// name resolves, measured on PostgreSQL 17. A name qualified by a schema other
// than pg_catalog is such a function whatever it is called, since the schema
// may hold a function of a built-in's name. A word the list misreads as a call
// only keeps a drop reported.
func CallsUnknownFunction(w []string) bool {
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
		case start < i-1 && (start != i-3 || w[start] != "PG_CATALOG"):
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
		return CreatesIndex(w)
	case "USING":
		return CreatesIndex(w) || at > 0 && w[at-1] == "EXCLUDE"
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
// the clock, a random source, the session or the catalog, and change neither
// the session nor any table.
var pureFunctions = map[string]bool{
	"ARRAY_AGG": true, "ARRAY_LENGTH": true, "ARRAY_POSITION": true, "ARRAY_TO_STRING": true, "CARDINALITY": true,
	"COLUMNPROPERTY": true, "COL_LENGTH": true, "COL_NAME": true, "CURRENT_DATABASE": true, "CURRENT_SCHEMA": true,
	"CURRENT_SCHEMAS": true, "CURRENT_SETTING": true, "DATABASE": true, "DATABASE_PRINCIPAL_ID": true, "DB_ID": true,
	"DB_NAME": true, "FORMAT": true, "FORMAT_TYPE": true, "GROUP_CONCAT": true, "HAS_COLUMN_PRIVILEGE": true,
	"HAS_SCHEMA_PRIVILEGE": true, "HAS_TABLE_PRIVILEGE": true, "INDEXPROPERTY": true, "INDEX_COL": true,
	"OBJECTPROPERTY": true, "OBJECTPROPERTYEX": true, "OBJECT_DEFINITION": true, "OBJECT_ID": true, "OBJECT_NAME": true,
	"OBJECT_SCHEMA_NAME": true, "PG_DESCRIBE_OBJECT": true, "PG_GET_CONSTRAINTDEF": true, "PG_GET_EXPR": true,
	"PG_GET_FUNCTIONDEF": true, "PG_GET_INDEXDEF": true, "PG_GET_USERBYID": true, "PG_GET_VIEWDEF": true,
	"PG_TABLE_IS_VISIBLE": true, "PG_TYPE_IS_VISIBLE": true, "QUOTENAME": true, "QUOTE_IDENT": true, "QUOTE_LITERAL": true,
	"SCHEMA": true, "SCHEMA_ID": true, "SCHEMA_NAME": true, "SERVERPROPERTY": true, "STRING_AGG": true, "SUSER_ID": true,
	"TO_JSONB": true, "TO_REGCLASS": true, "TO_REGNAMESPACE": true, "TO_REGPROC": true, "TO_REGPROCEDURE": true,
	"TO_REGROLE": true, "TO_REGTYPE": true, "TYPE_ID": true, "UNNEST": true, "USER_ID": true, "VERSION": true,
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

// readProcedures are the SQL Server system procedures whose effect their name
// and arguments show.
var readProcedures = map[string]bool{
	"SP_ADDEXTENDEDPROPERTY": true, "SP_DROPEXTENDEDPROPERTY": true, "SP_UPDATEEXTENDEDPROPERTY": true,
	"SP_EXECUTESQL": true, "SP_GETAPPLOCK": true, "SP_RELEASEAPPLOCK": true, "SP_RENAME": true, "SP_RENAMEDB": true,
}

// RunsUnread says what a statement runs that no part of its text shows, as the
// end of a sentence about the statement, and is empty for one that shows what
// it does. A CALL and an EXEC of a procedure run a body the server holds, and
// EXECUTE of a name runs a statement prepared elsewhere.
func RunsUnread(w []string) string {
	if len(w) < 2 {
		return ""
	}
	switch w[0] {
	case "CALL":
		return "calls a procedure, whose body is not read"
	case "EXEC", "EXECUTE":
		at := 1
		if HasWordPrefix(w[1:], "@") && len(w) > 4 && w[3] == "=" {
			// EXEC @result = p keeps what the procedure returns.
			at = 4
		}
		name := w[at:]
		for len(name) > 2 && IdentLike(name[0]) && name[1] == "." {
			name = name[2:]
		}
		if !IdentLike(name[0]) || name[0] == "IMMEDIATE" || readProcedures[NormalizeIdent(name[0])] {
			return ""
		}
		return "runs a procedure or a prepared statement, whose text is not read"
	default:
		return ""
	}
}
