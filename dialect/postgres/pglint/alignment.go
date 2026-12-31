package pglint

import (
	"cmp"
	"slices"
	"strings"

	"ptah.run/internal/lintkit"
	"ptah.run/internal/lintkit/pgtype"
)

// storedType is how a row holds a value of a type: the bytes it takes and the
// multiple of bytes it starts at. A length of 0 is a value of varying length,
// which starts wherever the column before it ends.
type storedType struct {
	length, alignment int
}

// rowStep is the multiple of bytes PostgreSQL rounds a row up to.
const rowStep = 8

// storedTypes are pg_type.typlen and typalign of the built-in types, the same
// on PostgreSQL 13 and 18, by the name [pgtype.Type] has or the one the type is
// written with.
var storedTypes = map[string]storedType{
	"boolean": {1, 1}, "smallint": {2, 2}, "integer": {4, 4}, "bigint": {8, 8},
	"real": {4, 4}, "double precision": {8, 8}, "money": {8, 8}, "oid": {4, 4}, "name": {64, 1}, "uuid": {16, 1},
	"date": {4, 4}, "time without time zone": {8, 8}, "time with time zone": {12, 8}, "interval": {16, 8},
	"timestamp without time zone": {8, 8}, "timestamp with time zone": {8, 8},
	"macaddr": {6, 4}, "macaddr8": {8, 4}, "pg_lsn": {8, 8}, "xid8": {8, 8},
	"point": {16, 8}, "line": {24, 8}, "lseg": {32, 8}, "box": {32, 8}, "circle": {24, 8},

	"numeric": {}, "character varying": {}, "character": {}, "bpchar": {}, "text": {}, "bytea": {}, "bit": {}, "bit varying": {},
	"json": {}, "jsonb": {}, "jsonpath": {}, "xml": {}, "inet": {}, "cidr": {}, "tsvector": {}, "tsquery": {}, "path": {}, "polygon": {},
	"int4range": {}, "int8range": {}, "numrange": {}, "daterange": {}, "tsrange": {}, "tstzrange": {},
}

// columnOrderCost answers the bytes the fixed-size columns of a CREATE TABLE
// take in each row, as declared and with the widest alignment first. The two are
// equal where another order saves nothing, and where the statement does not
// state the columns the table gets.
//
// A type the statement only names can be an enum, which takes 4 bytes, or one of
// varying length. The answer is the reading that loses less.
func columnOrderCost(words []string) (declared, aligned int) {
	types, ok := createdColumnTypes(words)
	if !ok {
		return 0, 0
	}
	declared, aligned = orderCost(types, storedType{})
	if enumDeclared, enumAligned := orderCost(types, storedType{4, 4}); enumDeclared-enumAligned < declared-aligned {
		return enumDeclared, enumAligned
	}
	return declared, aligned
}

// orderCost is [columnOrderCost] of types, where one [storedTypes] does not hold
// is unknown.
//
// PostgreSQL rounds each row up to 8 bytes, so in a table of fixed-size columns a
// smaller loss can save nothing. A column of varying length moves the end of the
// row, and a loss of n bytes then makes n rows of 8 a step shorter. It counts
// where that is most of them.
func orderCost(types []pgtype.Type, unknown storedType) (declared, aligned int) {
	var fixed []storedType
	varying := false
	for _, column := range types {
		stored, known := storedTypes[strings.ToLower(column.Base)]
		switch {
		case column.Array:
			stored = storedType{}
		case !known:
			stored = unknown
		}
		if stored.length == 0 {
			varying = true
			continue
		}
		fixed = append(fixed, stored)
	}
	declared = rowBytes(fixed)
	// A length that is no multiple of the alignment leaves a gap ahead of the
	// next column of that alignment, so such a column goes last among them.
	slices.SortStableFunc(fixed, func(a, b storedType) int {
		return cmp.Or(cmp.Compare(b.alignment, a.alignment), cmp.Compare(a.length%a.alignment, b.length%b.alignment))
	})
	aligned = rowBytes(fixed)
	if !varying {
		declared, aligned = roundedUp(declared, rowStep), roundedUp(aligned, rowStep)
	}
	if declared-aligned <= rowStep/2 {
		return declared, declared
	}
	return declared, aligned
}

// rowBytes is the length of a row of columns in their order.
func rowBytes(columns []storedType) int {
	end := 0
	for _, column := range columns {
		end = roundedUp(end, column.alignment) + column.length
	}
	return end
}

func roundedUp(bytes, step int) int { return (bytes + step - 1) / step * step }

// createdColumnTypes are the types of the columns a CREATE TABLE states, in
// order. A virtual generated column is left out, since a row holds no value of
// it. ok is false where the table also gets columns the statement does not
// state: from a query, a parent, a row type or LIKE.
func createdColumnTypes(words []string) (types []pgtype.Type, ok bool) {
	open := slices.Index(words, "(")
	if !lintkit.HasWordPrefix(words, "CREATE", "TABLE") || open < 0 || slices.Contains(words[:open], "OF") || lintkit.CreatesTableFromQuery(words) {
		return nil, false
	}
	depth, start := 0, open+1
	for at := open; at < len(words); at++ {
		switch words[at] {
		case "(", "[":
			depth++
			continue
		case ")", "]":
			depth--
		case ",":
		default:
			continue
		}
		if depth > 1 || depth == 1 && words[at] != "," {
			continue
		}
		column, stored, ok := columnType(words[start:at])
		if !ok {
			return nil, false
		}
		if stored {
			types = append(types, column)
		}
		start = at + 1
		if depth == 0 {
			return types, !slices.Contains(words[at:], "INHERITS")
		}
	}
	return nil, false
}

// withoutModifier is the words of a type without the first parenthesized list
// among them.
func withoutModifier(words []string) []string {
	open := slices.Index(words, "(")
	if open < 0 {
		return words
	}
	depth := 0
	for at := open; at < len(words); at++ {
		switch words[at] {
		case "(":
			depth++
		case ")":
			depth--
		}
		if depth == 0 {
			return slices.Concat(words[:open], words[at+1:])
		}
	}
	return words
}

// columnType reads the type of one element of a CREATE TABLE. stored is false
// for a table constraint and for a virtual generated column. ok is false for an
// element whose columns or type it cannot tell.
func columnType(element []string) (column pgtype.Type, stored, ok bool) {
	if len(element) < 2 || element[0] == "LIKE" {
		return pgtype.Type{}, false, false
	}
	switch element[0] {
	case "CONSTRAINT", "CHECK", "UNIQUE", "PRIMARY", "FOREIGN":
		return pgtype.Type{}, false, true
	case "EXCLUDE":
		if element[1] == "USING" || element[1] == "(" {
			return pgtype.Type{}, false, true
		}
	}
	end := slices.IndexFunc(element[1:], func(word string) bool {
		return lintkit.ColumnConstraintWord(word) || word == "STORAGE" || word == "COMPRESSION"
	}) + 1
	if end == 0 {
		end = len(element)
	}
	column, ok = pgtype.ParseAt(element, 1, end)
	if !ok {
		// The modifier is no length: geometry(Point, 4326), numeric(10, -2). It says
		// nothing about how the value is stored, and the name alone does.
		name := withoutModifier(element[1:end])
		column, ok = pgtype.ParseAt(name, 0, len(name))
	}
	virtual := lintkit.HasWordSeq(element[end:], "GENERATED", "ALWAYS", "AS", "(") && !slices.Contains(element[end:], "STORED")
	return column, !virtual, ok
}
