package sqlext_test

import (
	"errors"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/coverage"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlext"
)

// writes returns a header writer that writes entries whatever the coverage.
func writes(entries ...coverage.Object) func(schemaext.Coverage) ([]coverage.Object, error) {
	return func(schemaext.Coverage) ([]coverage.Object, error) {
		return entries, nil
	}
}

// TestSet_Limits_HappyPath returns the header entries of every owner of the
// target, in the order of the set's extensions, and none for another target,
// for a document that names none, or for an owner without a writer.
func TestSet_Limits_HappyPath(t *testing.T) {
	set := must.Must(sqlext.NewSet(
		sqlext.Extension{Owner: "example.org/a", Targets: []string{"a"}, Header: []coverage.Kind{"secret"},
			Coverage: noClaim, Limits: writes(coverage.Object{Kind: "secret", Name: "k"})},
		sqlext.Extension{Owner: "example.org/b", Targets: []string{"a", "b"}, Header: []coverage.Kind{"vault"},
			Coverage: noClaim, Limits: writes(coverage.Object{Kind: "vault"})},
		sqlext.Extension{Owner: "example.org/c", Targets: []string{"a"}, Header: []coverage.Kind{"other"}, Coverage: noClaim},
	))
	tests := []struct {
		name   string
		target string
		want   []coverage.Object
	}{
		{name: "two owners of the target", target: "a", want: []coverage.Object{{Kind: "secret", Name: "k"}, {Kind: "vault"}}},
		{name: "one owner of the target", target: "b", want: []coverage.Object{{Kind: "vault"}}},
		{name: "a target without owners", target: "c"},
		{name: "no target", target: ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			limits, err := set.Limits(test.target, schemaext.Coverage{})

			c.Assert(err, qt.IsNil)
			c.Assert(limits, qt.DeepEquals, test.want)
		})
	}
}

// TestSet_Limits_FailurePath refuses an entry of a kind its owner does not
// read back, which the reader would take for a common record or refuse, and
// returns the writer's own error with the owner named.
func TestSet_Limits_FailurePath(t *testing.T) {
	failed := errors.New("no coverage")
	t.Run("a kind the owner does not read", func(t *testing.T) {
		c := qt.New(t)
		set := must.Must(sqlext.NewSet(sqlext.Extension{Owner: "example.org/a", Targets: []string{"a"},
			Header: []coverage.Kind{"secret"}, Coverage: noClaim, Limits: writes(coverage.Object{Kind: "table"})}))

		limits, err := set.Limits("a", schemaext.Coverage{})

		c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
		c.Assert(err, qt.ErrorMatches, `.*example.org/a writes a "table" header entry it does not read`)
		c.Assert(limits, qt.IsNil)
	})
	t.Run("the writer's error", func(t *testing.T) {
		c := qt.New(t)
		set := must.Must(sqlext.NewSet(sqlext.Extension{Owner: "example.org/a", Targets: []string{"a"},
			Header: []coverage.Kind{"secret"}, Coverage: noClaim,
			Limits: func(schemaext.Coverage) ([]coverage.Object, error) { return nil, failed }}))

		limits, err := set.Limits("a", schemaext.Coverage{})

		c.Assert(err, qt.ErrorIs, failed)
		c.Assert(err, qt.ErrorMatches, `header of example.org/a: no coverage`)
		c.Assert(limits, qt.IsNil)
	})
}

func TestNewSet_RefusesLimitsWithoutAReader_FailurePath(t *testing.T) {
	c := qt.New(t)
	_, err := sqlext.NewSet(sqlext.Extension{
		Owner: "example.org/a", Targets: []string{"a"},
		Header: []coverage.Kind{"secret"}, Limits: writes(coverage.Object{Kind: "secret"}),
	})

	c.Assert(err, qt.ErrorMatches, `SQL extension of example.org/a writes limits without a coverage reader and header kinds`)
}
