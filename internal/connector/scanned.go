package connector

import "strconv"

// ScannedPage is the rows of one query as the driver scanned them.
type ScannedPage struct {
	// Names holds each column's name as the result set reports it.
	Names []string
	// Types holds each column's database type name, "" where the driver names
	// none.
	Types []string
	Rows  [][]any
}

// Reread is a second query about a page whose values the driver did not scan as
// the database holds them.
type Reread struct {
	// Query takes the arguments the first query took. A first query that
	// cannot be read twice, such as one that writes, makes Query fail, and the
	// first page is kept.
	Query string
	// Apply returns the page to read, from the first page and from what Query
	// returned.
	Apply func(first, second ScannedPage) ScannedPage
}

// RunsOutsideTransaction returns false: a transaction holds any query.
func (Base) RunsOutsideTransaction(string) bool { return false }

// PreparesPages returns false: a plain query reads every value.
func (Base) PreparesPages() bool { return false }

// RereadScanned returns nil: the driver scans a row as the database holds it.
func (Base) RereadScanned(string, ScannedPage) *Reread { return nil }

// BindText returns value: a number compares as itself.
func (Base) BindText(_ string, value any) any { return value }

// ScalarText returns a number or a boolean that [Service.BindScanned] returned
// as its text, and any other value as it is.
func ScalarText(value any) any {
	switch typed := value.(type) {
	case int64:
		return strconv.FormatInt(typed, 10)
	case uint64:
		return strconv.FormatUint(typed, 10)
	case float64:
		return strconv.FormatFloat(typed, 'g', -1, 64)
	case bool:
		return strconv.FormatBool(typed)
	default:
		return value
	}
}

// BindScanned returns value in the width every driver takes: a signed integer
// as int64, an unsigned one as uint64 and a float32 as float64. Every other
// value is returned as scanned.
func (Base) BindScanned(_ string, value any) (any, error) {
	switch typed := value.(type) {
	case int:
		return int64(typed), nil
	case int8:
		return int64(typed), nil
	case int16:
		return int64(typed), nil
	case int32:
		return int64(typed), nil
	case uint:
		return uint64(typed), nil
	case uint8:
		return uint64(typed), nil
	case uint16:
		return uint64(typed), nil
	case uint32:
		return uint64(typed), nil
	case float32:
		return float64(typed), nil
	default:
		return value, nil
	}
}
