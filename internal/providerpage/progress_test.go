package providerpage_test

import (
	"strconv"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/providerpage"
	"ptah.run/provider-sdk/provider"
)

// advanceEmpty advances progress over as many pages without a row as one read
// accepts in a row, each with a token of its own.
func advanceEmpty(c *qt.C, progress *providerpage.Progress, prefix string) {
	c.Helper()
	for i := range providerpage.MaxEmptyPages {
		c.Assert(progress.Advance("row", 0, prefix+strconv.Itoa(i)), qt.IsNil)
	}
}

// A read goes on over empty pages with fresh tokens, and a page with a row
// starts the count again.
func TestProgressAdvance_HappyPath(t *testing.T) {
	c := qt.New(t)
	var progress providerpage.Progress
	advanceEmpty(c, &progress, "a")
	c.Assert(progress.Advance("row", 1, "held"), qt.IsNil)
	advanceEmpty(c, &progress, "b")
}

func TestProgressAdvance_FailurePath(t *testing.T) {
	t.Run("a token of an earlier page", func(t *testing.T) {
		c := qt.New(t)
		var progress providerpage.Progress
		c.Assert(progress.Advance("row", 1, "a"), qt.IsNil)
		c.Assert(progress.Advance("row", 1, "b"), qt.IsNil)
		err := progress.Advance("row", 1, "a")
		c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
		c.Assert(err, qt.ErrorMatches, ".*unfinished row page repeats the token of an earlier page")
	})
	t.Run("no token", func(t *testing.T) {
		c := qt.New(t)
		var progress providerpage.Progress
		c.Assert(progress.Advance("row", 1, ""), qt.ErrorIs, provider.ErrProtocol)
	})
	t.Run("one empty page too many", func(t *testing.T) {
		c := qt.New(t)
		var progress providerpage.Progress
		advanceEmpty(c, &progress, "a")
		err := progress.Advance("verification", 0, "last")
		c.Assert(err, qt.ErrorIs, provider.ErrProtocol)
		c.Assert(err, qt.ErrorMatches, ".*the provider returned more than 1000 verification pages in a row without a row")
	})
}
