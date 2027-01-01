package deporder_test

import (
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/deporder"
)

// chainedTypes are count composite types, each over the one before it and
// seven built-in types.
func chainedTypes(count int) []deporder.UserType {
	types := make([]deporder.UserType, count)
	for i := range types {
		types[i] = deporder.UserType{Name: fmt.Sprintf("app.c%04d", i), References: []string{
			fmt.Sprintf("app.c%04d[]", i-1), "integer", "text", "numeric(10,2)", "timestamptz", "varchar(20)", "boolean", "date",
		}}
	}
	return types
}

// TestUserTypeOrder_CostGrowsWithTheTypes orders a number of types and eight
// times as many. Normalizing every name of the set for each reference asks
// for sixty-four times the allocations. Their number does not depend on how
// busy the machine is, as a time does.
func TestUserTypeOrder_CostGrowsWithTheTypes(t *testing.T) {
	for _, test := range []struct {
		name  string
		order func([]deporder.UserType) []string
		first string
	}{
		{name: "create", order: deporder.UserTypesForCreate, first: "app.c0000"},
		{name: "drop", order: deporder.UserTypesForDrop, first: "app.c0799"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			few, many := chainedTypes(100), chainedTypes(800)
			c.Assert(test.order(many)[0], qt.Equals, test.first)

			short := testing.AllocsPerRun(1, func() { test.order(few) })
			long := testing.AllocsPerRun(1, func() { test.order(many) })

			c.Assert(long < 16*short, qt.IsTrue, qt.Commentf("%v allocations for 100 types, %v for 800", short, long))
		})
	}
}
