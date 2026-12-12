package chviewstorage_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/chviewstorage"
)

// TestSettings pins the clause both the read of view storage and the replay's
// session check run.
func TestSettings(t *testing.T) {
	c := qt.New(t)

	c.Assert(chviewstorage.Settings, qt.Equals, "SETTINGS show_table_uuid_in_table_create_query_if_not_nil = 1")
}
