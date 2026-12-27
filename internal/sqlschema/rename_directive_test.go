package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
	"ptah.run/internal/sqlschema"
)

func TestReadRefusesAtlasRenameDirective(t *testing.T) {
	c := qt.New(t)
	_, _, err := sqlschema.Read([]byte("CREATE TABLE t (\n  -- atlas:renamed_from legacy_email\n  email text\n);"), "postgres")
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, ".*line 2: atlas:renamed_from requires an explicit rename migration")
}

func TestReadAcceptsATextLiteralContainingAnAtlasRenameDirective(t *testing.T) {
	c := qt.New(t)
	_, _, err := sqlschema.Read([]byte("CREATE TABLE t (email text DEFAULT 'a\n-- atlas:renamed_from legacy_email');"), "postgres")
	c.Assert(err, qt.IsNil)
}
