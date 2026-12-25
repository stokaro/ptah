package mysqlindex

import (
	"slices"
	"strings"
)

var longTypes = []string{
	"tinytext", "text", "mediumtext", "longtext", "tinyblob", "blob", "mediumblob", "longblob", "json",
}

// HoldsNoWhole reports a column type that a key of MySQL takes only with a prefix length, or
// not at all. MySQL answers 1170 to a TEXT or BLOB column without one and 3152 to a JSON column.
// MariaDB answers 1170 in a primary key. It gives an index over the column alone a prefix, and
// keeps a UNIQUE key over it as a hash.
func HoldsNoWhole(columnType string) bool {
	words := strings.FieldsFunc(strings.ToLower(columnType), func(r rune) bool { return r == ' ' || r == '(' })
	return len(words) > 0 && slices.Contains(longTypes, words[0])
}
