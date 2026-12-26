package mssqlconnect

import (
	"strings"
	"time"

	"ptah.run/internal/connector"
)

// BindText gives a number as its text, since a string column compared with a
// numeric argument is converted to a number.
func (Service) BindText(_ string, value any) any { return connector.ScalarText(value) }

// BindScanned binds a time as its RFC 3339 text. go-mssqldb binds a time.Time
// as datetimeoffset, which a datetime column does not equal and a time column
// cannot be compared with. It binds bytes as varbinary, so an exact number,
// which the driver scans as the bytes of its text, is bound as a string.
func (s Service) BindScanned(databaseType string, value any) (any, error) {
	switch typed := value.(type) {
	case time.Time:
		return typed.Format(time.RFC3339Nano), nil
	case []byte:
		switch strings.ToUpper(databaseType) {
		case "DECIMAL", "NUMERIC", "MONEY", "SMALLMONEY":
			return string(typed), nil
		}
	}
	return s.Base.BindScanned(databaseType, value)
}
