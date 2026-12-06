package mysql

import (
	"context"
	"fmt"

	"ptah.run/internal/readscope"
	"ptah.run/internal/sqlmode"
)

// refuseStoredProgramMode keeps a body whose parsing rules the model cannot
// carry out of every plan, export and rollback derived from a catalog read.
// Routines and triggers use the same predicate: a mode can change the meaning
// of either body. Matching the current session is not enough, because a saved
// migration or exported schema can run in another session. The current session
// is checked too: a default-mode body recreated under PIPES_AS_CONCAT changes
// its meaning in the other direction.
func refuseStoredProgramMode(kind, database, name, stored, session string) error {
	for _, source := range []struct {
		name string
		mode string
	}{
		{name: "stored", mode: stored},
		{name: "session", mode: session},
	} {
		if mode := sqlmode.ParsingMode(source.mode); mode != "" {
			return fmt.Errorf("cannot read %s %q: %s sql_mode includes %s, which Ptah cannot preserve "+
				"when recreating the body; manage this object in migration SQL that restores its stored sql_mode",
				kind, database+"."+name, source.name, mode)
		}
	}
	return nil
}

// heldSQLMode is the sql_mode a routine or a trigger is read with: the stored
// one, without the modes that decide only how the server reads the text
// ([sqlmode.Held]).
//
// On a database the run built ([readscope.IsBuilt]), an object that holds the
// reading session's mode holds the mode of the session that built it, which
// the source did not state: a migration directory replayed on a dev database
// creates each object under the dev session's mode unless a file sets
// another. Such an object is read with no mode, as a declaration that states
// none, so a plan derived from it creates the object under the mode of the
// session that runs the plan. Read with the dev session's mode, a rollback,
// a checkpoint or a generated migration would give the object that mode, and
// every routine the target holds under another mode would read as changed.
func heldSQLMode(ctx context.Context, stored, session string) *string {
	if readscope.IsBuilt(ctx) && sqlmode.Same(stored, session) {
		return nil
	}
	return new(sqlmode.Held(stored))
}
