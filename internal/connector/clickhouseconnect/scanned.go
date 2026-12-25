package clickhouseconnect

import (
	"strings"
	"time"
)

// BindScanned binds a DateTime or DateTime64 value as its RFC 3339 text.
// clickhouse-go writes a time.Time argument to the second, so a DateTime64
// value bound as one loses its fraction.
func (s Service) BindScanned(databaseType string, value any) (any, error) {
	if moment, ok := value.(time.Time); ok && strings.Contains(databaseType, "DateTime") {
		return moment.Format(time.RFC3339Nano), nil
	}
	return s.Base.BindScanned(databaseType, value)
}
