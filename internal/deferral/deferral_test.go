package deferral_test

import (
	"context"
	"errors"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/deferral"
)

// recorder is a settler that counts its settles and answers err.
type recorder struct {
	name    string
	err     error
	settled *[]string
}

func (r *recorder) Settle(context.Context) error {
	*r.settled = append(*r.settled, r.name)
	return r.err
}

func TestWithin_HappyPath(t *testing.T) {
	c := qt.New(t)
	var settled []string

	err := deferral.Within(c.Context(), func(ctx context.Context) error {
		run := deferral.From(ctx)
		first := deferral.Join(run, "a", func() *recorder { return &recorder{name: "a", settled: &settled} })
		again := deferral.Join(run, "a", func() *recorder { return &recorder{name: "a2", settled: &settled} })
		deferral.Join(run, "b", func() *recorder { return &recorder{name: "b", settled: &settled} })
		c.Assert(again, qt.Equals, first)
		c.Assert(settled, qt.HasLen, 0)
		return nil
	})

	c.Assert(err, qt.IsNil)
	c.Assert(settled, qt.DeepEquals, []string{"a", "b"})
}

// TestWithin_NestedRunSettlesOnItsOwn runs a run inside another: the inner
// body's settler is judged when the inner run ends, and the outer run holds
// none of it.
func TestWithin_NestedRunSettlesOnItsOwn(t *testing.T) {
	c := qt.New(t)
	var settled []string

	err := deferral.Within(c.Context(), func(outer context.Context) error {
		inner := deferral.Within(outer, func(ctx context.Context) error {
			deferral.Join(deferral.From(ctx), "inner", func() *recorder { return &recorder{name: "inner", settled: &settled} })
			return nil
		})
		c.Assert(settled, qt.DeepEquals, []string{"inner"})
		return inner
	})

	c.Assert(err, qt.IsNil)
	c.Assert(settled, qt.DeepEquals, []string{"inner"})
}

func TestFrom_HappyPath(t *testing.T) {
	c := qt.New(t)

	c.Assert(deferral.From(c.Context()), qt.IsNil)
}

func TestWithin_FailurePath(t *testing.T) {
	t.Run("the body fails", func(t *testing.T) {
		c := qt.New(t)
		var settled []string
		bodyFailure := errors.New("statement 3 failed")

		err := deferral.Within(c.Context(), func(ctx context.Context) error {
			deferral.Join(deferral.From(ctx), "a", func() *recorder { return &recorder{name: "a", settled: &settled} })
			return bodyFailure
		})

		c.Assert(err, qt.Equals, bodyFailure)
		c.Assert(settled, qt.HasLen, 0)
	})
	t.Run("settlers fail", func(t *testing.T) {
		c := qt.New(t)
		var settled []string
		first, second := errors.New("unit A is INVALID"), errors.New("unit B is INVALID")

		err := deferral.Within(c.Context(), func(ctx context.Context) error {
			run := deferral.From(ctx)
			deferral.Join(run, "a", func() *recorder { return &recorder{name: "a", err: first, settled: &settled} })
			deferral.Join(run, "b", func() *recorder { return &recorder{name: "b", err: second, settled: &settled} })
			return nil
		})

		c.Assert(err, qt.ErrorIs, first)
		c.Assert(err, qt.ErrorIs, second)
		c.Assert(settled, qt.DeepEquals, []string{"a", "b"})
	})
}

// other is a settler of a second type, for the key collision.
type other struct{}

func (other) Settle(context.Context) error { return nil }

func TestJoin_FailurePath(t *testing.T) {
	c := qt.New(t)
	var settled []string

	err := deferral.Within(c.Context(), func(ctx context.Context) error {
		run := deferral.From(ctx)
		deferral.Join(run, "a", func() *recorder { return &recorder{name: "a", settled: &settled} })
		c.Assert(func() { deferral.Join(run, "a", func() other { return other{} }) },
			qt.PanicMatches, `deferral: key a holds a \*deferral_test.recorder`)
		return nil
	})

	c.Assert(err, qt.IsNil)
}
