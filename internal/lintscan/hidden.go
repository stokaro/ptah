package lintscan

import (
	"ptah.run/core/lintext"
	"ptah.run/internal/lintkit"
)

// HidesWhatItRuns reports a statement whose own words do not show what the
// server runs for it: one that carries others ([Mode.Carries]), a call of a
// procedure or of a prepared statement, and a SELECT of a function that may do
// more than compute a value.
//
// A run that judges such a statement by what it changed in a dev database asks
// this twice, of the statement the replay sends and of the one lint read, and
// pairs the two by their order. So both sides ask here.
func (m Mode) HidesWhatItRuns(statement lintext.Statement) bool {
	if len(statement.Words) == 0 {
		return false
	}
	switch statement.Words[0] {
	case "DO":
		return true
	case "SELECT", "VALUES":
		return lintkit.CallsUnknownFunction(statement.Words)
	}
	if lintkit.RunsUnread(statement.Words) != "" {
		return true
	}
	_, carries := m.Carries(statement)
	return carries
}
