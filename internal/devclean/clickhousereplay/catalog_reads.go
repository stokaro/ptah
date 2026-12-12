package clickhousereplay

import (
	"context"
	"errors"
	"fmt"
	"strings"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"

	"ptah.run/internal/devclean/replay"
)

// accessDenied is the code the server refuses a read of a table the user may
// not read with (ACCESS_DENIED), and unknownTable the code of a table the
// server does not have (UNKNOWN_TABLE).
const (
	accessDenied int32 = 497
	unknownTable int32 = 60
)

// catalogRead is a system table the read of what a replay created takes facts
// from, and the facts it holds.
type catalogRead struct {
	table string
	holds string
}

// catalogReads are the system tables whose refused read changes the schema
// read after a replay without an error. Measured on 24.10 and 26.11, a user
// whose grants name only its dev database may read system.tables,
// system.columns and system.settings, and is refused these with code 497
// under the server's default access control
// (select_from_system_db_requires_grant). The reader reports what such a
// refusal hides as uninspected, and a checkpoint written from that read
// leaves the skipping index out, or writes the view without its REFRESH
// clause, and exits 0.
var catalogReads = []catalogRead{
	{table: "system.data_skipping_indices", holds: "skipping indexes"},
	{table: "system.view_refreshes", holds: "refresh schedules"},
}

// refuseUnreadableCatalog refuses a session whose user may not read a table of
// [catalogReads], before the replay creates anything. A table the server does
// not have holds nothing to read. The reader reads system.merge_tree_settings
// and system.server_settings only for a nullable sorting key or a Replicated
// engine without arguments; a refused read of those fails the run with the
// server's message, and the cleanup after it still runs, so they are not
// checked here.
func refuseUnreadableCatalog(ctx context.Context, session replay.Session) error {
	var tables, holds []string
	for _, read := range catalogReads {
		var rows uint64
		err := session.QueryRowContext(ctx, "SELECT count() FROM "+read.table+" WHERE 0").Scan(&rows)
		var exception *clickhousedriver.Exception
		switch {
		case errors.As(err, &exception) && exception.Code == accessDenied:
			tables = append(tables, read.table)
			holds = append(holds, read.holds)
		case errors.As(err, &exception) && exception.Code == unknownTable:
		case err != nil:
			return fmt.Errorf("read whether the dev session may read %s: %w", read.table, err)
		}
	}
	if len(tables) == 0 {
		return nil
	}
	return &replay.SessionRefusal{Reason: fmt.Sprintf("the dev connection's user may not read %s (code %d), from "+
		"which Ptah reads the %s of what the run creates; a read the server refuses leaves them out of the result "+
		"without an error, so the result would miss them; grant SELECT on %s to that user",
		strings.Join(tables, " and "), accessDenied, strings.Join(holds, " and "), strings.Join(tables, " and "))}
}
