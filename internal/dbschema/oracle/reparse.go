package oracle

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"ptah.run/internal/sqlrunner"
)

// reparsingRunner is the runner a [Reader] queries the data dictionary
// through. A query the server answers with ORA-12847 is sent again, up to
// [reparseAttempts] times in all, and the last answer is returned.
//
// Oracle raises ORA-12847, retry parsing due to concurrent DDL operation, when
// a dictionary query meets DDL another session runs at that moment, and the
// message asks the client to parse the statement again. Nothing ran: the
// statement failed at its parse, and on Oracle a failed statement leaves the
// transaction around it as it was, so the same query asks the same question
// again. Seen on the Oracle 19c CI leg as `read constraints: ORA-12847` while
// another test changed its own schema (stokaro/ptah#7473).
//
// Only QueryContext is retried. The reader sends every dictionary query
// through it, and the error arrives with the parse, before a row does.
type reparsingRunner struct {
	sqlrunner.Runner
}

// reparseAttempts is how many times [reparsingRunner] sends a query the
// server answers with ORA-12847, and reparsePause how long it waits before the
// second, twice that before the third, and so on.
const (
	reparseAttempts = 5
	reparsePause    = 100 * time.Millisecond
)

// oracleConcurrentDDL is ORA-12847, retry parsing due to concurrent DDL
// operation.
const oracleConcurrentDDL = 12847

// QueryContext runs query, and runs it again while the server answers
// ORA-12847, up to [reparseAttempts] times in all. A context that ends while
// it waits stops it with both errors.
func (r reparsingRunner) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	for attempt := 1; ; attempt++ {
		rows, err := r.Runner.QueryContext(ctx, query, args...)
		if err == nil || attempt == reparseAttempts || !concurrentDDL(err) {
			return rows, err
		}
		select {
		case <-ctx.Done():
			return nil, errors.Join(err, ctx.Err())
		case <-time.After(time.Duration(attempt) * reparsePause):
		}
	}
}

// concurrentDDL reports whether err is the server's ORA-12847, read by its
// number, which keeps it working against a server answering in a language
// other than English.
func concurrentDDL(err error) bool {
	code, ok := oracleErrorCode(err)
	return ok && code == oracleConcurrentDDL
}
