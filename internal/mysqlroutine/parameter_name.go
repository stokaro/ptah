package mysqlroutine

import "strings"

// ParameterName writes a routine parameter's name as a CREATE FUNCTION or
// CREATE PROCEDURE statement takes it: as it is where the server reads it as
// a name unquoted, and between backquotes, each backquote doubled, where it
// does not. A name holding a character other than a letter, a digit, an
// underscore or a dollar sign, a name that begins with a digit, and a reserved
// word are quoted.
//
// information_schema.PARAMETERS reports a name's value, so a name the author
// wrote quoted reads back as text no server parses: a name p`q, which a
// statement writes between backquotes with the backquote doubled, reads back
// as p`q, and the name select as select. Measured on MySQL 26.10 and MariaDB 12.3: every word in
// [reservedParameterNames] is refused unquoted as a parameter's name, with
// Error 1064, on one of the two servers or both.
func ParameterName(name string) string {
	if plainName(name) {
		return name
	}
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

// plainName reports whether a server reads name unquoted as a name.
func plainName(name string) bool {
	if name == "" || name[0] >= '0' && name[0] <= '9' {
		return false
	}
	for index := range len(name) {
		switch character := name[index]; {
		case character >= 'a' && character <= 'z', character >= 'A' && character <= 'Z',
			character >= '0' && character <= '9', character == '_', character == '$', character >= 0x80:
		default:
			return false
		}
	}
	_, reserved := reservedParameterNames[strings.ToLower(name)]
	return !reserved
}

// unquoteName returns the value of a name written between backquotes, and
// any other name as it is.
func unquoteName(name string) string {
	if len(name) < 2 || name[0] != '`' || name[len(name)-1] != '`' {
		return name
	}
	return strings.ReplaceAll(name[1:len(name)-1], "``", "`")
}

// reservedParameterNames are the words MySQL 26.10 or MariaDB 12.3 refuses,
// unquoted, as a routine parameter's name, in lower case. Each word of
// information_schema.KEYWORDS on either server was declared as the name of
// the one parameter of a function, and these are the declarations a server
// refused.
var reservedParameterNames = wordSet(
	"accessible", "add", "all", "alter", "analyze", "and", "as", "asc",
	"asensitive", "before", "between", "bigint", "binary", "blob", "both", "by",
	"call", "cascade", "case", "change", "char", "character", "check",
	"collate", "column", "condition", "constraint", "continue", "conversion",
	"convert", "create", "cross", "cube", "cume_dist", "current_date",
	"current_path", "current_role", "current_time", "current_timestamp",
	"current_user", "cursor", "database", "databases", "day_hour",
	"day_microsecond", "day_minute", "day_second", "dec", "decimal", "declare",
	"default", "delayed", "delete", "delete_domain_id", "dense_rank", "desc",
	"describe", "deterministic", "distinct", "distinctrow", "div",
	"do_domain_ids", "double", "drop", "dual", "each", "else", "elseif",
	"empty", "enclosed", "escaped", "except", "exists", "exit", "explain",
	"external", "false", "fetch", "first_value", "float", "float4", "float8",
	"for", "force", "foreign", "from", "fulltext", "function", "generated",
	"get", "grant", "group", "grouping", "groups", "having", "high_priority",
	"hour_microsecond", "hour_minute", "hour_second", "if", "ignore",
	"ignore_domain_ids", "in", "index", "infile", "inner", "inout",
	"insensitive", "insert", "int", "int1", "int2", "int3", "int4", "int8",
	"integer", "intersect", "interval", "into", "io_after_gtids",
	"io_before_gtids", "is", "iterate", "join", "json_table", "key", "keys",
	"kill", "lag", "last_value", "lateral", "lead", "leading", "leave", "left",
	"library", "like", "limit", "linear", "lines", "load", "localtime",
	"localtimestamp", "lock", "long", "longblob", "longtext", "loop",
	"low_priority", "master_demote_to_replica", "master_demote_to_slave",
	"match", "maxvalue", "mediumblob", "mediumint", "mediumtext", "middleint",
	"minute_microsecond", "minute_second", "mod", "modifies", "natural",
	"no_write_to_binlog", "not", "nth_value", "ntile", "null", "numeric", "of",
	"offset", "on", "optimize", "optimizer_costs", "option", "optionally", "or",
	"order", "out", "outer", "outfile", "over", "page_checksum",
	"parse_vcol_expr", "partition", "percent_rank", "portion", "precision",
	"primary", "procedure", "purge", "qualify", "range", "rank", "read",
	"read_write", "reads", "real", "recursive", "ref_system_id", "references",
	"regexp", "release", "rename", "repeat", "replace", "require", "resignal",
	"restrict", "return", "returning", "revoke", "right", "rlike", "row",
	"row_number", "rows", "schema", "schemas", "second_microsecond", "select",
	"sensitive", "separator", "set", "show", "signal", "smallint", "spatial",
	"specific", "sql", "sql_after_gtids", "sql_before_gtids", "sql_big_result",
	"sql_calc_found_rows", "sql_small_result", "sqlexception", "sqlstate",
	"sqlwarning", "ssl", "starting", "stats_auto_recalc", "stats_persistent",
	"stats_sample_pages", "stored", "straight_join", "system", "table",
	"tablesample", "terminated", "then", "tinyblob", "tinyint", "tinytext",
	"to", "trailing", "trigger", "true", "undo", "union", "unique", "unlock",
	"unsigned", "update", "usage", "use", "using", "utc_date", "utc_time",
	"utc_timestamp", "values", "varbinary", "varchar", "varcharacter",
	"varying", "vector", "virtual", "when", "where", "while", "window", "with",
	"write", "xor", "year_month", "zerofill", "zone",
)

// wordSet returns words as a set.
func wordSet(words ...string) map[string]struct{} {
	set := make(map[string]struct{}, len(words))
	for _, word := range words {
		set[word] = struct{}{}
	}
	return set
}

// Collation is a character set and one of its collations, as
// information_schema reports them for a database or a routine's string type.
type Collation struct {
	Charset   string
	Collation string
}

// CharacterSetClause returns the clause a routine's string parameter or
// result has to be declared with, after its type, to be created again with
// stored, the character set and collation the server reports for it: empty
// where stored is the database's, " charset <name>" where only the character
// set differs and the collation is that set's default, charsetDefault, and "
// charset <name> collate <name>" otherwise. A type with no character set,
// which a number or a binary string is, takes no clause.
//
// information_schema reports the type without the clause, in DTD_IDENTIFIER,
// and the character set and collation in columns of their own. A routine
// created again from the type alone takes the database's character set: a
// function declared RETURNS varchar(10) CHARSET latin1 in a utf8mb4 database
// came back returning utf8mb4. The collation is written with its character
// set, because MySQL refuses COLLATE without CHARACTER SET in a routine's
// parameter or result with Error 1235.
func CharacterSetClause(stored, database Collation, charsetDefault string) string {
	charset := strings.ToLower(stored.Charset)
	collation := strings.ToLower(stored.Collation)
	switch {
	case charset == "" || charset == "binary":
		return ""
	case charset == strings.ToLower(database.Charset) && collation == strings.ToLower(database.Collation):
		return ""
	case collation == "" || collation == strings.ToLower(charsetDefault):
		return " charset " + charset
	default:
		return " charset " + charset + " collate " + collation
	}
}
