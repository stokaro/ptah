package pgextension_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemaext"
	"ptah.run/feature/pgextension"
)

// TestWithServerInstalled_HappyPath adds an observation, in pg_catalog with
// no version and no comment, of each extension the server installs that the
// objects do not hold, keeps what the objects say of one they hold, and
// leaves the objects it was given as they were.
func TestWithServerInstalled_HappyPath(t *testing.T) {
	c := qt.New(t)
	stated := pgextension.ObservedExtension{Schema: "public", Comment: new("statements")}
	objects := must.Must(schemaext.NewObjects(must.Must(pgextension.ObservedObject(pgextension.Ref("pg_stat_statements"), stated))))

	got, err := pgextension.WithServerInstalled(objects, []string{"pg_stat_statements", "postgres_fdw"})

	c.Assert(err, qt.IsNil)
	c.Assert(pgextension.Names(got), qt.DeepEquals, []string{"pg_stat_statements", "postgres_fdw"})
	held := must.Must(got.All())
	c.Assert(held[0].Value, qt.DeepEquals, &stated)
	c.Assert(held[1].Value, qt.DeepEquals, &pgextension.ObservedExtension{Schema: "pg_catalog"})
	c.Assert(pgextension.Names(objects), qt.DeepEquals, []string{"pg_stat_statements"})
}

// TestWithServerInstalled_NoneListed returns the objects as they are when the
// server installs no extension.
func TestWithServerInstalled_NoneListed(t *testing.T) {
	c := qt.New(t)

	got, err := pgextension.WithServerInstalled(schemaext.Objects{}, nil)

	c.Assert(err, qt.IsNil)
	c.Assert(got.IsZero(), qt.IsTrue)
}

// TestWithServerInstalled_FailurePath refuses a name no extension identity can
// carry, and returns no objects.
func TestWithServerInstalled_FailurePath(t *testing.T) {
	c := qt.New(t)

	got, err := pgextension.WithServerInstalled(schemaext.Objects{}, []string{""})

	c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
	c.Assert(got.IsZero(), qt.IsTrue)
}
