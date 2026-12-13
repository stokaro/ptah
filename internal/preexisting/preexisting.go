// Package preexisting decides which objects a checkpoint leaves out because
// the server held them before its replay, and writes the note that names
// them. A checkpoint resets its shadow database and replays a migration
// history there, and an object that belongs to the server rather than to the
// database, such as a ClickHouse workload entity or a role, survives the
// reset. The checkpoint writes only what the replay created, so its read
// leaves a workload entity out ([ptah.run/internal/readscope.Held]), and
// [LeaveOutRoles] takes the roles out of the read; without the note the file
// reads as if the server held nothing.
package preexisting

import (
	"fmt"
	"io"
	"strings"

	"ptah.run/core/objectidentity"
)

// Report writes one note naming the objects held, and nothing when held is
// empty or w is nil.
func Report(w io.Writer, held []objectidentity.ID) {
	if w == nil || len(held) == 0 {
		return
	}
	names := make([]string, len(held))
	for i, ref := range held {
		names[i] = ref.String()
	}
	noun := "objects"
	if len(held) == 1 {
		noun = "object"
	}
	_, _ = fmt.Fprintf(w, "note: the checkpoint leaves out %d %s the server held before the replay: %s\n",
		len(held), noun, strings.Join(names, ", "))
}
