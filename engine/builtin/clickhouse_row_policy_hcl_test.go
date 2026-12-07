package builtin_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/coverage"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/atlashclrender"
	"ptah.run/internal/builtintest"
)

// unreadPolicies is a declaration of orders whose row policies the
// description did not inspect, with the not-described record notDescribed.
func unreadPolicies(notDescribed coverage.Set) *schemamodel.Database {
	declared := ordersWithPolicy(nil)
	declared.FeatureCoverage = must.Must(chschema.RowPolicyCoverage(schemaext.Desired,
		schemaext.Knowledge{State: schemaext.Uninspected, Reason: "the account may not read system.row_policies"}, nil))
	declared.NotDescribed = notDescribed
	return declared
}

// A description whose row policies were not inspected, and which records
// them as not described, exports to HCL with the record in the header, and a
// plan from the parsed document keeps the policy the server holds, as a plan
// from the description itself does.
func TestClickHouseRowPolicyHCLExportOfAnUnreadModel_HappyPath(t *testing.T) {
	c := qt.New(t)
	runtime := builtintest.Runtime()
	declared := unreadPolicies(coverage.Set{}.With(coverage.Refused(coverage.Policy)))
	c.Assert(clickHousePolicyPlan(c, declared), qt.HasLen, 0)

	encoded, err := atlashclrender.Render(declared, atlashclrender.Options{HCL: runtime.HCL(), Dialect: platform.ClickHouse})
	c.Assert(err, qt.IsNil)
	c.Assert(string(encoded.Data), qt.Contains, "// ptah:not-described policy")
	reloaded, err := atlashcl.ParseWithOptions(c.Context(), encoded.Data, "schema.hcl", atlashcl.Options{HCL: runtime.HCL()})
	c.Assert(err, qt.IsNil)

	c.Assert(clickHousePolicyPlan(c, reloaded), qt.HasLen, 0)
}

// A description that carries the uninspected model and no not-described
// record would export as a document that declares no policy and records no
// limit, and a plan from it would drop the policy the server holds
// (stokaro/ptah#7222). The export refuses it instead.
func TestClickHouseRowPolicyHCLExportOfAnUnreadModel_FailurePath(t *testing.T) {
	c := qt.New(t)
	runtime := builtintest.Runtime()

	encoded, err := atlashclrender.Render(unreadPolicies(coverage.Set{}), atlashclrender.Options{HCL: runtime.HCL(), Dialect: platform.ClickHouse})

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `.*ClickHouse row policies cannot be exported: the description did not inspect them .* and records no not-described policy.*`)
	c.Assert(encoded.Data, qt.IsNil)
}
