package clickhouse

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

// executeDistributed requires an explicit success row from every host.
// Exec would discard host failures when the server reports them as rows.
func (w *Writer) executeDistributed(ctx context.Context, statement string, args ...any) error {
	rows, err := w.db.QueryContext(ctx, statement, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		return err
	}
	var host, detail sql.NullString
	var status, remaining sql.NullInt64
	dest := make([]any, len(columns))
	for i, name := range columns {
		switch strings.ToLower(name) {
		case "host", "hosts":
			dest[i] = &host
		case "status":
			dest[i] = &status
		case "error":
			dest[i] = &detail
		case "num_hosts_remaining":
			dest[i] = &remaining
		default:
			dest[i] = new(any)
		}
	}
	seen := 0
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return err
		}
		seen++
		if !status.Valid || status.Int64 != 0 || detail.String != "" {
			return fmt.Errorf("host %q did not report success (status %v)", host.String, status)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if seen == 0 || !remaining.Valid || remaining.Int64 != 0 {
		return fmt.Errorf("received %d host results without confirmation that all hosts completed", seen)
	}
	return rows.Close()
}
