package descriptor_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/descriptor"
)

// withComparison is a descriptor stating comparison.
func withComparison(comparison descriptor.Comparison) descriptor.Dialect {
	described := head("alpha")
	described.Comparison = comparison
	return described
}

func TestNewRegistry_Comparison_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		described descriptor.Dialect
	}{
		{name: "a name the server gives every primary key", described: withComparison(descriptor.Comparison{PrimaryKeyName: "PRIMARY"})},
		{name: "a primary key the server keeps no name for", described: withComparison(descriptor.Comparison{PrimaryKeyUnnamed: true})},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			registry, err := descriptor.NewRegistry(test.described)

			c.Assert(err, qt.IsNil)
			got, found := registry.Lookup("alpha")
			c.Assert(found, qt.IsTrue)
			c.Assert(got.Equal(test.described), qt.IsTrue)
		})
	}
}

// TestNewRegistry_Comparison_FailurePath pins the refusal of a descriptor
// saying both that the server keeps no name for a primary key and which name
// it gives every one. A reader of the first drops the name a declaration
// gives the key and a reader of the second compares against it, so they
// cannot both hold.
func TestNewRegistry_Comparison_FailurePath(t *testing.T) {
	c := qt.New(t)

	registry, err := descriptor.NewRegistry(withComparison(descriptor.Comparison{PrimaryKeyName: "PRIMARY", PrimaryKeyUnnamed: true}))

	c.Assert(err, qt.ErrorIs, descriptor.ErrInvalidDescriptor)
	c.Assert(err, qt.ErrorMatches, `invalid dialect descriptor: dialect "alpha": a primary key the server keeps no name for cannot be named "PRIMARY"`)
	c.Assert(registry, qt.IsNil)
}
