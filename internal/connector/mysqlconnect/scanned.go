package mysqlconnect

import (
	"encoding/binary"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"ptah.run/internal/connector"
)

// RereadScanned reads a page through a prepared statement when it holds a
// FLOAT. The text protocol, which go-sql-driver uses for a query without
// arguments, sends a FLOAT with six significant digits, and the number read
// from them equals no stored value. The binary protocol sends the value.
func (Service) RereadScanned(query string, page connector.ScannedPage) (*connector.Reread, error) {
	if !slices.ContainsFunc(page.Rows, holdsFloat32) {
		return nil, nil
	}
	return &connector.Reread{
		Query:    query,
		Prepared: true,
		Apply: func(_, second connector.ScannedPage) (connector.ScannedPage, error) {
			return second, nil
		},
	}, nil
}

func holdsFloat32(row []any) bool {
	return slices.ContainsFunc(row, func(value any) bool {
		_, ok := value.(float32)
		return ok
	})
}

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
	case name == "GEOMETRY", name == "VECTOR", s.HoldsBytes(name):
		return raw, nil
	default:
		return string(raw), nil
	}
}
