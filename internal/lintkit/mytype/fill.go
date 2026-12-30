package mytype

import (
	"slices"

	"ptah.run/internal/lintkit"
)

// ImplicitFill reports the value MySQL assigns to existing rows. skip
// covers types filled by another mechanism and those outside this check.
// A blank value without skip leaves the missing-default check in charge.
func ImplicitFill(dialect string, w, source []string, column string) (value string, skip bool) {
	for _, added := range lintkit.AddedColumns(w, false) {
		if source[added.Name] != column || added.Name+1 >= added.End {
			continue
		}
		start := added.Name + 1
		def := w[start:added.End]
		if added.Constraints(w).Generated || slices.Contains(def, "AUTO_INCREMENT") {
			return "", true
		}
		return implicitColumnValue(dialect, def, source[start:added.End])
	}
	return "", false
}

func implicitColumnValue(dialect string, def, source []string) (value string, skip bool) {
	switch def[0] {
	case "INT", "INTEGER", "BIGINT", "MEDIUMINT", "SMALLINT", "TINYINT", "DECIMAL", "DEC", "NUMERIC", "FLOAT", "DOUBLE", "REAL", "BIT", "BOOL", "BOOLEAN", "YEAR":
		return "0", false
	case "VARCHAR", "CHAR", "VARBINARY", "BINARY", "SET":
		return "''", false
	case "ENUM":
		if len(def) > 2 && def[1] == "(" {
			return source[2], false
		}
	case "TIME":
		return "'00:00:00'", false
	case "TIMESTAMP":
		return "'0000-00-00 00:00:00'", false
	case "TINYTEXT", "TEXT", "MEDIUMTEXT", "LONGTEXT", "BLOB", "TINYBLOB", "MEDIUMBLOB", "LONGBLOB", "JSON":
		if dialect == "mariadb" {
			return "''", false
		}
		return "", true
	case "DATE":
		if dialect == "mariadb" {
			return "'0000-00-00'", false
		}
	case "DATETIME":
		if dialect == "mariadb" {
			return "'0000-00-00 00:00:00'", false
		}
	case "GEOMETRY", "GEOMETRYCOLLECTION", "POLYGON", "POINT", "LINESTRING", "MULTILINESTRING", "MULTIPOINT", "MULTIPOLYGON":
		if dialect == "mariadb" {
			return "an empty spatial value", false
		}
	}
	return "", false
}
