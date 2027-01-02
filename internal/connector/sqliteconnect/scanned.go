package sqliteconnect

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/connector"
)

// storedTextMark is put before a stored text so that no driver reads it as a
// time again.
const storedTextMark = "t"

// RereadScanned reads a page again when the driver turned a stored value into a
// time. Both SQLite drivers read the text of a DATE, DATETIME or TIMESTAMP
// column as a time, and writing that time back gives another spelling, which
// SQLite compares as text. The second query selects every column as an
// expression, which has no declared type, so the drivers hand it over as
// stored. It reads the query as a common table expression, which holds no
// statement that writes, so such a query is never run twice.
func (Service) RereadScanned(query string, page connector.ScannedPage) *connector.Reread {
	if !slices.ContainsFunc(page.Rows, holdsTime) {
		return nil
	}
	statements := sqlutil.SplitStatementsWithoutCommentsForDialect(query, platform.SQLite)
	if len(statements) != 1 {
		return nil
	}
	names := make([]string, len(page.Types))
	selected := make([]string, len(page.Types))
	for index := range page.Types {
		name := fmt.Sprintf("c%d", index)
		names[index] = name
		selected[index] = fmt.Sprintf("CASE typeof(%[1]s) WHEN 'text' THEN '%[2]s' || %[1]s ELSE +%[1]s END", name, storedTextMark)
	}
	return &connector.Reread{
		Query: fmt.Sprintf("WITH ptah_stored_page(%s) AS (\n%s\n) SELECT %s FROM ptah_stored_page",
			strings.Join(names, ", "), statements[0], strings.Join(selected, ", ")),
		Apply: storedPage,
	}
}

// BindScanned refuses a time. RereadScanned replaces each one with its stored
// text, so one left over is of a query that cannot be read again.
func (s Service) BindScanned(databaseType string, value any) (any, error) {
	if _, ok := value.(time.Time); ok {
		return nil, errors.New("the driver reads it as a time, and its stored text cannot be read back " +
			"from this query: select it with CAST(... AS TEXT)")
	}
	return s.Base.BindScanned(databaseType, value)
}

func holdsTime(row []any) bool {
	return slices.ContainsFunc(row, func(value any) bool {
		_, ok := value.(time.Time)
		return ok
	})
}

// storedPage removes the mark from each stored text of the second read.
func storedPage(first, second connector.ScannedPage) connector.ScannedPage {
	rows := make([][]any, len(second.Rows))
	for index, row := range second.Rows {
		rows[index] = make([]any, len(row))
		for position, value := range row {
			if text, ok := value.(string); ok {
				value = strings.TrimPrefix(text, storedTextMark)
			}
			rows[index][position] = value
		}
	}
	first.Rows = rows
	return first
}
