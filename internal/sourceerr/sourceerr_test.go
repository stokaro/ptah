package sourceerr_test

import (
	"io/fs"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sourceerr"
)

func TestUnreadableKeepsTextAndBothErrors(t *testing.T) {
	c := qt.New(t)
	cause := &fs.PathError{Op: "open", Path: "schema.yaml", Err: fs.ErrPermission}

	marked := sourceerr.Unreadable(cause)

	c.Assert(marked.Error(), qt.Equals, cause.Error())
	c.Assert(marked, qt.ErrorIs, sourceerr.ErrUnreadable)
	c.Assert(marked, qt.ErrorIs, cause)
	c.Assert(marked, qt.ErrorIs, fs.ErrPermission)
	c.Assert(sourceerr.IsUnreadable(marked), qt.IsTrue)
}

func TestUnreadableNilStaysNil(t *testing.T) {
	c := qt.New(t)

	c.Assert(sourceerr.Unreadable(nil), qt.IsNil)
	c.Assert(sourceerr.IsUnreadable(nil), qt.IsFalse)
	c.Assert(sourceerr.IsUnreadable(&fs.PathError{Op: "open", Path: "schema.yaml", Err: fs.ErrPermission}), qt.IsFalse)
}
