package connector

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
	// Query takes the arguments the first query took.
	Query string
	// Prepared runs Query through a prepared statement, which some drivers
	// read over another protocol.
	Prepared bool
	// Apply returns the page to read, from the first page and from what Query
	// returned.
	Apply func(first, second ScannedPage) (ScannedPage, error)
}

// RereadScanned returns nil: the driver scans a row as the database holds it.
func (Base) RereadScanned(string, ScannedPage) (*Reread, error) { return nil, nil }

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
