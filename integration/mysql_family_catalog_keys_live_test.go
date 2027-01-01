//go:build integration

package integration_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/capability"
	"ptah.run/internal/capabilityprobe"
	"ptah.run/internal/dbtarget"
)

// TestMySQLFamilyHasNoPostgreSQLCatalogLive asks a server for the two relations
// the keys name and compares its answer with what Ptah reports for it. The
// probe decides both keys here, so a preset that carried the PostgreSQL answer
// shows as a disagreement and not as a row nobody asked. The probe creates a
// database of its own, which takes an administrative account.
func TestMySQLFamilyHasNoPostgreSQLCatalogLive(t *testing.T) {
	for _, engine := range []dbtarget.Engine{dbtarget.MySQLAdmin, dbtarget.MariaDBAdmin} {
		t.Run(engine.String(), func(t *testing.T) {
			c := qt.New(t)
			target := dbtarget.URL(c, engine)

			report, err := capabilityprobe.Run(c.Context(), target)
			c.Assert(err, qt.IsNil)
			output := runPtahNative(c, "db", "capabilities", "--db-url", target)

			for _, key := range []capability.Capability{capability.CatalogPartitions, capability.CatalogRecursiveCTE} {
				row := report.Rows[slices.IndexFunc(report.Rows, func(row capabilityprobe.Row) bool { return row.Capability == key })]
				c.Assert(row.Observed, qt.IsTrue, qt.Commentf("%+v", row))
				c.Assert(row.ServerDoes, qt.IsFalse, qt.Commentf("%+v", row))
				c.Assert(row.Mismatch(), qt.IsFalse, qt.Commentf("%+v", row))
				c.Assert(output, qt.Matches, `(?s).*\n\s+`+string(key)+`\s+unsupported\n.*`)
			}
		})
	}
}
