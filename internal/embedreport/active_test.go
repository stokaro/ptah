package embedreport_test

import (
	"context"
	"errors"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/embedreport"
	"ptah.run/internal/embedstore"
)

type unreadablePointer struct {
	embedstore.Store
	err error
}

func (s unreadablePointer) Pointer(context.Context, string, string) (embedstore.Pointer, error) {
	return embedstore.Pointer{}, s.err
}

func TestActivePointerDoesNotHideAReadFailure(t *testing.T) {
	c := qt.New(t)
	failure := errors.New("access denied")
	_, err := embedreport.ActivePointer(t.Context(), unreadablePointer{err: failure}, "public", "docs")
	c.Assert(err, qt.ErrorIs, failure)
	c.Assert(err.Error(), qt.Contains, embedstore.PointerTable)
}

func TestActivePointerAcceptsTheFirstGeneration(t *testing.T) {
	c := qt.New(t)
	active, err := embedreport.ActivePointer(t.Context(), unreadablePointer{err: embedstore.ErrNotFound}, "public", "docs")
	c.Assert(err, qt.IsNil)
	c.Assert(active, qt.Equals, "")
}
