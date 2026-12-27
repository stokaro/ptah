package pgtypename

import (
	"slices"
	"strings"
)

// grammarNames maps the spellings PostgreSQL's grammar has for its own types
// to the names the catalog holds the types under. The grammar reads such a
// spelling before any name is looked up, so an unquoted float is the built-in
// type wherever a type called float is declared, and "float" is not.
var grammarNames = map[string]string{
	"int": "int4", "integer": "int4", "smallint": "int2", "bigint": "int8",
	"real": "float4", "float": "float8", "double precision": "float8",
	"decimal": "numeric", "dec": "numeric", "numeric": "numeric",
	"boolean": "bool", "bit": "bit", "bit varying": "varbit",
	"character": "bpchar", "char": "bpchar", "nchar": "bpchar",
	"national character": "bpchar", "national char": "bpchar",
	"character varying": "varchar", "char varying": "varchar", "varchar": "varchar",
	"nchar varying": "varchar", "national character varying": "varchar", "national char varying": "varchar",
	"timestamp": "timestamp", "timestamp without time zone": "timestamp", "timestamp with time zone": "timestamptz",
	"time": "time", "time without time zone": "time", "time with time zone": "timetz",
	"interval": "interval", "json": "json",
}

// serialNames are the spellings CREATE TABLE replaces by an integer type and a
// sequence, with the name of that type.
var serialNames = map[string]string{
	"serial": "int4", "serial4": "int4", "bigserial": "int8", "serial8": "int8", "smallserial": "int2", "serial2": "int2",
}

// SerialInteger is the integer type a serial declaration stores, or empty
// for any other declaration.
func SerialInteger(spelling string) string {
	return catalogSpellings[serialNames[strings.ToLower(strings.TrimSpace(spelling))]]
}

// catalogNames are the types of pg_catalog, which the server searches ahead of
// every other schema, so a name without a schema reaches them first.
var catalogNames = strings.Fields(`
	aclitem any anyarray anycompatible anycompatiblearray anycompatiblemultirange
	anycompatiblenonarray anycompatiblerange anyelement anyenum anymultirange
	anynonarray anyrange bit bool box bpchar bytea char cid cidr circle cstring
	date datemultirange daterange event_trigger fdw_handler float4 float8
	gtsvector index_am_handler inet int2 int2vector int4 int4multirange int4range
	int8 int8multirange int8range internal interval json jsonb jsonpath
	language_handler line lseg macaddr macaddr8 money name numeric nummultirange
	numrange oid oidvector path pg_brin_bloom_summary
	pg_brin_minmax_multi_summary pg_ddl_command pg_dependencies pg_lsn
	pg_mcv_list pg_ndistinct pg_node_tree pg_snapshot point polygon record
	refcursor regclass regcollation regconfig regdictionary regnamespace regoper
	regoperator regproc regprocedure regrole regtype table_am_handler text tid
	time timestamp timestamptz timetz trigger tsm_handler tsmultirange tsquery
	tsrange tstzmultirange tstzrange tsvector txid_snapshot unknown uuid varbit
	varchar void xid xid8 xml`)

// GrammarName returns the catalog name of the built-in type the grammar reads
// words as, such as float8 for double precision, and false for any other
// words. words are lower-case and separated by single spaces.
func GrammarName(words string) (string, bool) {
	name, ok := grammarNames[words]
	return name, ok
}

// BuiltIn reports whether a spelling names one of PostgreSQL's own types: by
// the grammar, by a serial word, or by a name of pg_catalog, which may name
// that schema. A quoted spelling is a catalog name alone, in its letter case.
// A modifier list and array markers change nothing. Any other name is a type
// somebody created.
func BuiltIn(spelling string) bool {
	if ref, ok := Parse(spelling); ok && (ref.Quoted || ref.Schema != "") {
		return (ref.Schema == "" || ref.Schema == "pg_catalog") && slices.Contains(catalogNames, ref.Name)
	}
	words, _, _ := splitWords(spelling)
	_, grammar := grammarNames[words]
	_, serial := serialNames[words]
	return grammar || serial || slices.Contains(catalogNames, words)
}

// FormatName returns the words format_type prints for a built-in type that
// takes no modifier, such as a routine's argument, and false for a name that is
// none, a quoted name among them. name is the type's name alone, in any letter
// case.
func FormatName(name string) (string, bool) {
	words, modifier, array := splitWords(name)
	if modifier != "" || array || strings.Contains(name, `"`) || !BuiltIn(words) {
		return "", false
	}
	return WithoutModifier(words), true
}

// IntegerWidens reports that the integer type after holds more than the
// integer type before. Both are spellings [Format] wrote.
func IntegerWidens(before, after string) bool {
	widths := []string{"smallint", "integer", "bigint"}
	at := slices.Index(widths, before)
	return at >= 0 && at < slices.Index(widths, after)
}
