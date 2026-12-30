// Package pgroleaccess validates PostgreSQL role attributes on input and
// before rendering a programmatically constructed statement.
package pgroleaccess

import (
	"fmt"
	"math"
	"strings"
	"time"
)

// CheckLimit accepts PostgreSQL's unlimited sentinel and session counts.
func CheckLimit(n int64) error {
	if n < -1 || n > math.MaxInt32 {
		return fmt.Errorf("CONNECTION LIMIT must be between -1 and %d", math.MaxInt32)
	}
	return nil
}

// Expiration normalizes a date or ISO timestamp to UTC with PostgreSQL
// microsecond precision. A date without a zone means midnight UTC.
func Expiration(value string) (string, error) {
	value = strings.TrimSpace(value)
	switch strings.ToLower(value) {
	case "infinity", "-infinity":
		return strings.ToLower(value), nil
	}
	for _, layout := range []string{time.RFC3339Nano, time.DateOnly, time.DateTime, "2006-01-02 15:04:05Z07:00", "2006-01-02 15:04:05Z07"} {
		if stamp, err := time.Parse(layout, value); err == nil {
			return stamp.UTC().Round(time.Microsecond).Format(time.RFC3339Nano), nil
		}
	}
	return "", fmt.Errorf("VALID UNTIL requires an ISO date, timestamp or infinity")
}
