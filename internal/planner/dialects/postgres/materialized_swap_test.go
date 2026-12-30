package postgres_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/planext"
	"ptah.run/engine/builtin"
	"ptah.run/migration/planner"
)

func TestPostgresMaterializedSwap(t *testing.T) {
	c := qt.New(t)
	indexes := []rebuildIndex{{name: "totals_idx", relation: "order_totals", column: "total", unique: true}}
	live := rebuildState{skuType: liveSKU, objects: []rebuildObject{orderTotals}, indexes: indexes}
	declared := rebuildState{skuType: declaredSKU, objects: []rebuildObject{orderTotalsChanged}, indexes: indexes}
	plan := func() ([]string, error) {
		return planner.GenerateSchemaDiffSQLStatementsWithOptions(t.Context(), must.Must(builtin.New()), compareRebuild(c, live, declared), "postgres", planext.Options{Statements: planext.StatementStyleExact, MaterializedLockSafe: true})
	}
	sql, err := plan()
	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.HasLen, 3)
	c.Assert(sql[0], qt.Contains, `CREATE MATERIALIZED VIEW "ptah_mv_`)
	c.Assert(sql[1], qt.Contains, `CREATE UNIQUE INDEX "ptah_idx_`)
	c.Assert(sql[2], qt.Matches, `(?s)DO .*DROP MATERIALIZED VIEW "order_totals";.*ALTER MATERIALIZED VIEW .* RENAME TO "order_totals";.*ALTER INDEX .* RENAME TO "totals_idx";.*`)
	live.objects = append(live.objects, orderTop)
	declared.objects = append(declared.objects, orderTop)
	sql, err = plan()
	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, "order_top depends on this view")
	c.Assert(strings.Join(sql, ""), qt.Equals, "")
}
