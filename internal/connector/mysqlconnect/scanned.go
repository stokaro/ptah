package mysqlconnect

import (
	"encoding/binary"
	"fmt"
	"strconv"
	"strings"

	"ptah.run/internal/connector"
)

// PreparesPages reports true. The text protocol, which go-sql-driver uses for a
// query without arguments, sends a FLOAT with six significant digits, and the
// number read from them equals no stored value. A prepared statement is read
// over the binary protocol, which sends the value.
func (Service) PreparesPages() bool { return true }

// BindScanned reads the bytes the driver scans for most columns by the column's
// type. A binary column keeps them. Text, exact numbers and dates are bound as
// a string, which compares under the column's collation even where the driver
// writes arguments into the statement. A BIT is bound as the number its bytes
// spell, and an unsigned BIGINT above the signed range as that number.
func (s Service) BindScanned(databaseType string, value any) (any, error) {
	raw, ok := value.([]byte)
	if !ok {
		return s.Base.BindScanned(databaseType, value)
	}
	switch name := strings.ToUpper(databaseType); {
	case name == "BIT":
		if len(raw) > 8 {
			return nil, fmt.Errorf("a BIT value of %d bytes does not fit 64 bits", len(raw))
		}
		var whole [8]byte
		copy(whole[8-len(raw):], raw)
		return binary.BigEndian.Uint64(whole[:]), nil
	case name == "UNSIGNED BIGINT":
		return strconv.ParseUint(string(raw), 10, 64)
	case s.HoldsBytes(name):
		return raw, nil
	default:
		return string(raw), nil
	}
}

// BindText gives a number as its text. A string column compared with a numeric
// argument is converted to a number, so 05 and 5.0 would equal 5, while an
// integer column compared with a string still compares exactly. A BIT stays a
// number, since a string compared with one is read as bytes.
func (Service) BindText(databaseType string, value any) any {
	if strings.EqualFold(databaseType, "BIT") {
		return value
	}
	return connector.ScalarText(value)
}

// HoldsBytes keeps a geometry's SRID and shape together. The driver
// reports GEOMETRY for every spatial subtype.
func (s Service) HoldsBytes(databaseType string) bool {
	name, _, _ := strings.Cut(strings.ToUpper(databaseType), "(")
	switch name {
	case "GEOMETRY", "POINT", "LINESTRING", "POLYGON", "MULTIPOINT", "MULTILINESTRING", "MULTIPOLYGON", "GEOMETRYCOLLECTION", "VECTOR":
		return true
	default:
		return s.Base.HoldsBytes(databaseType)
	}
}

// RowValue reads bits as the same unsigned integer a bound key uses.
func (s Service) RowValue(databaseType string, scanned any) (any, error) {
	name, _, _ := strings.Cut(databaseType, "(")
	if strings.EqualFold(name, "BIT") {
		return s.BindScanned(name, scanned)
	}
	return scanned, nil
}
