package mysql

import (
	"fmt"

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
