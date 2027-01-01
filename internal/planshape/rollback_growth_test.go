package planshape_test

import (
	"fmt"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/internal/planshape"
)

// wideChange is a plan that changes two columns, adds three and creates an
// index on each of count tables, and the plan that undoes it in the same order.
func wideChange(count int) (forward, rollback []ast.Node) {
	for i := range count {
		table := fmt.Sprintf("t%04d", i)
		index := table + "_a"
		for _, name := range []string{"a", "b"} {
			forward = append(forward, alter(table, &ast.ModifyColumnOperation{Column: nullable(name, "bigint")}))
			rollback = append(rollback, alter(table, &ast.ModifyColumnOperation{Column: nullable(name, "int")}))
		}
		for _, name := range []string{"c", "d", "e"} {
			forward = append(forward, alter(table, addColumn(name)))
			rollback = append(rollback, alter(table, dropColumn(name)))
		}
		forward = append(forward, ast.NewIndex(index, table, "a"))
		rollback = append(rollback, ast.NewDropIndex(index).SetTable(table))
	}
	return forward, rollback
}

// TestAlignRollback_CostGrowsWithTheSteps orders the rollback of a number of
// tables and of eight times as many. Comparing every step with every later one
// asks for sixty-four times the allocations. Their number does not depend on
// how busy the machine is, as a time does.
func TestAlignRollback_CostGrowsWithTheSteps(t *testing.T) {
	c := qt.New(t)
	allocations := func(count int) float64 {
		forward, rollback := wideChange(count)
		return testing.AllocsPerRun(1, func() { planshape.AlignRollback(platform.Postgres, forward, slices.Clone(rollback), nil) })
	}

	short, long := allocations(25), allocations(200)

	c.Assert(long < 16*short, qt.IsTrue, qt.Commentf("%v allocations for 25 tables, %v for 200", short, long))
}
