package lintbaseline_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/lintext"
	"ptah.run/core/platform"
	"ptah.run/internal/lintbaseline"
)

// TestListedObjects lists the kinds the dialect's descriptor names for a read
// on a dialect without user-defined types, in the order the linter knows them.
// A dialect no descriptor declares lists nothing, so every drop on it is judged
// as a drop of something there. What a PostgreSQL read lists depends on what
// the reader recorded, which only a server answers; the live test under
// integration/dbschema/postgres drives it.
func TestListedObjects(t *testing.T) {
	for _, row := range []struct {
		name, dialect string
		want          []lintext.BaselineObjectKind
	}{
		{"MySQL", platform.MySQL, []lintext.BaselineObjectKind{lintext.BaselineView, lintext.BaselineTrigger}},
		{"SQLite", platform.SQLite, []lintext.BaselineObjectKind{lintext.BaselineView, lintext.BaselineTrigger}},
		{"a dialect no descriptor declares", "nosuch", nil},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(lintbaseline.ListedObjects(&catalog.Database{}, row.dialect), qt.DeepEquals, row.want)
		})
	}
}
