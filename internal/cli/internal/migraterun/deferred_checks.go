package migraterun

import (
	"fmt"
	"strings"
)

// DeferredChecksNotice names the migrations whose checks a dry run validated
// but did not evaluate, one label for each, and is empty for none. A preview
// that quietly answers fewer questions than it was asked is worse than one
// that says so. A label is the version a file spells, which a migrator's
// order key is not in every directory; see [migrator.Migrator.VersionLabel].
func DeferredChecksNotice(labels []string) string {
	if len(labels) == 0 {
		return ""
	}
	noun := "migrations"
	if len(labels) == 1 {
		noun = "migration"
	}
	return fmt.Sprintf(
		"Deferred checks for %d %s (%s): a dry run does not create the state they assert on, so they are evaluated on apply.\n",
		len(labels),
		noun,
		strings.Join(labels, ", "),
	)
}
