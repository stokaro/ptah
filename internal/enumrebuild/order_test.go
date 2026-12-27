package enumrebuild_test

import (
	"bytes"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config"
	"ptah.run/core/difftypes"
	"ptah.run/internal/enumrebuild"
)

func TestRequestReorder_HappyPath(t *testing.T) {
	tests := []struct {
		value string
		want  bool
	}{{value: "1", want: true}, {value: "true", want: true}, {value: "0"}}
	for _, test := range tests {
		t.Run(test.value, func(t *testing.T) {
			c := qt.New(t)
			t.Setenv(enumrebuild.ReorderEnvVar, test.value)
			opts := &config.CompareOptions{}

			err := enumrebuild.RequestReorder(opts)

			c.Assert(err, qt.IsNil)
			c.Assert(opts.RebuildReorderedEnums, qt.Equals, test.want)
			c.Assert(opts.ReorderRequest, qt.Equals, "PTAH_POSTGRES_ENUM_REORDER=1")
		})
	}
}

// TestRequestReorder_FailurePath keeps a value that is no boolean from reading
// as no request.
func TestRequestReorder_FailurePath(t *testing.T) {
	for _, value := range []string{"yes", ""} {
		t.Run("value "+value, func(t *testing.T) {
			c := qt.New(t)
			t.Setenv(enumrebuild.ReorderEnvVar, value)

			err := enumrebuild.RequestReorder(&config.CompareOptions{})

			c.Assert(err, qt.ErrorMatches, `invalid boolean value ".*" for PTAH_POSTGRES_ENUM_REORDER`)
			c.Assert(enumrebuild.CheckRequest(), qt.ErrorMatches, `invalid boolean value ".*" for PTAH_POSTGRES_ENUM_REORDER`)
		})
	}
}

// TestKeepOrder pins what a diff keeps of an enum whose order stays: the values
// it gains, and nothing where it gains none. An enum that loses a value, or
// whose order somebody asked for, stays whole.
func TestKeepOrder(t *testing.T) {
	c := qt.New(t)
	order := difftypes.EnumDiff{EnumName: "a", Reordered: true, ReorderRequest: "ASK=1", HeldValues: []string{"x", "y"}, DeclaredValues: []string{"y", "x"}}
	gains := difftypes.EnumDiff{EnumName: "b", Reordered: true, ValuesAdded: []string{"z"}, HeldValues: []string{"x", "y"}, DeclaredValues: []string{"y", "z", "x"}}
	loses := difftypes.EnumDiff{EnumName: "c", Reordered: true, ValuesRemoved: []string{"z"}}
	asked := difftypes.EnumDiff{EnumName: "d", Reordered: true, RebuildForOrder: true}
	diff := &difftypes.SchemaDiff{EnumsModified: []difftypes.EnumDiff{order, gains, loses, asked}}

	got, kept := enumrebuild.KeepOrder(diff)

	added := gains
	added.Reordered = false
	c.Assert(got.EnumsModified, qt.DeepEquals, []difftypes.EnumDiff{added, loses, asked})
	c.Assert(kept, qt.DeepEquals, []string{enumrebuild.OrderKept(order), enumrebuild.OrderKept(gains)})
	c.Assert(kept[0], qt.Matches, `enum a has its values in the order \('x', 'y'\), and the schema declares \('y', 'x'\)\. .* Set ASK=1 to plan it`)
	c.Assert(kept[1], qt.Matches, `enum b .* and locks those tables`, qt.Commentf("a caller with no way to ask names none"))
	c.Assert(diff.EnumsModified, qt.DeepEquals, []difftypes.EnumDiff{order, gains, loses, asked}, qt.Commentf("the input is left as it was"))
}

// TestPlans pins which diff a plan says something about: a change, or an order it
// leaves as it is.
func TestPlans(t *testing.T) {
	c := qt.New(t)
	order := &difftypes.SchemaDiff{EnumsModified: []difftypes.EnumDiff{{Reordered: true}}}
	added := &difftypes.SchemaDiff{EnumsModified: []difftypes.EnumDiff{{ValuesAdded: []string{"x"}}}}

	c.Assert(enumrebuild.Plans(order), qt.IsTrue)
	c.Assert(enumrebuild.Plans(added), qt.IsTrue)
	c.Assert(enumrebuild.Plans(&difftypes.SchemaDiff{}), qt.IsFalse)
}

func TestReportKept(t *testing.T) {
	c := qt.New(t)
	var out bytes.Buffer

	enumrebuild.ReportKept(&out, []string{"enum a stays"})
	enumrebuild.ReportKept(nil, []string{"enum a stays"})

	c.Assert(out.String(), qt.Equals, "warning: Not planned: enum a stays.\n")
}
