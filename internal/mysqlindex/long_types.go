package mysqlindex

import (
	"slices"
	"strings"
)

var longTypes = []string{
	"tinytext", "text", "mediumtext", "longtext", "tinyblob", "blob", "mediumblob", "longblob", "json",
}

// HoldsNoWhole reports a column type that no key of MySQL or MariaDB holds whole. A key
// takes a TEXT or BLOB column with a prefix length, and answers 1170 without one. MySQL
// answers 3152 to a key over a JSON column, which MariaDB stores as LONGTEXT.
func HoldsNoWhole(columnType string) bool {
	words := strings.FieldsFunc(strings.ToLower(columnType), func(r rune) bool { return r == ' ' || r == '(' })
	return len(words) > 0 && slices.Contains(longTypes, words[0])
}
