package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/sqlschema"
)

// An Oracle NOCACHE is a cache of 0, which is how USER_SEQUENCES reports it and
// how the Oracle renderer writes a cache of 0 back, so a file `schema inspect`
// wrote reads as the sequence it read.
func TestRead_SequenceNoCache_HappyPath(t *testing.T) {
	c := qt.New(t)

	database, _, err := sqlschema.Read([]byte("CREATE SEQUENCE s START WITH 1 NOCACHE;"), platform.Oracle)

	c.Assert(err, qt.IsNil)
	c.Assert(database.Sequences, qt.HasLen, 1)
	c.Assert(database.Sequences[0].Cache, qt.IsNotNil)
	c.Assert(*database.Sequences[0].Cache, qt.Equals, int64(0))
}

// PostgreSQL has no NOCACHE, and a file for it that writes one is refused
// rather than read as a cache it cannot create.
func TestRead_SequenceNoCache_FailurePath(t *testing.T) {
	c := qt.New(t)

	database, _, err := sqlschema.Read([]byte("CREATE SEQUENCE s NOCACHE;"), platform.Postgres)

	c.Assert(err, qt.ErrorMatches, `(?s).*unsupported CREATE SEQUENCE option: NOCACHE.*`)
	c.Assert(database, qt.DeepEquals, schemamodel.Database{})
}
