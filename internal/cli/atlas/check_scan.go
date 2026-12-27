package atlas

import (
	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/envbool"
)

// atlasCheckScanEnvVar asks the verbs of this surface that plan a schema
// change to add a CHECK constraint without the SELECTs that scan the rows the
// table holds for one it refuses, which a ClickHouse plan writes because its
// ADD CONSTRAINT checks only the rows written after it. The native commands
// bind the same name to --skip-check-scan; this surface takes no flag the
// pinned binary lacks, so it reads the variable alone.
const atlasCheckScanEnvVar = "PTAH_SKIP_CHECK_SCAN"

// atlasCheckScan is the declaration of the variable, made once, on the verbs
// that own it. See [ptah.run/internal/envbool]. It is
// [ptah.run/internal/envbool.Gated]: the scans are statements only Ptah
// plans, on an engine the pinned community binary has no driver for, so the
// variable changes a plan that binary cannot make. It loosens a safety
// statement rather than restoring or tightening one, which is what
// [ptah.run/internal/envbool.Retained] is for, so strict mode refuses it.
var atlasCheckScan = envbool.New(atlasCheckScanEnvVar, false, envbool.Gated)

// atlasValueRoundingEnvVar asks two kinds of verb of this surface to convert a
// column to a type that rounds or cuts the values it converts without reading
// the values its table holds. A verb that plans a schema change refuses such a plan
// while a row holds a value the conversion would round or cut, and `migrate
// apply` and `migrate down` refuse a migration whose check of kind
// rounded-values finds such a row; with the variable the plan reads no rows
// and either migration direction skips those checks. Native commands ask with
// --allow-value-rounding; this surface takes no flag the pinned binary lacks,
// so it reads a variable instead.
// The same request permits time-zone loss and waives time-zone-loss checks.
const atlasValueRoundingEnvVar = "PTAH_ALLOW_VALUE_ROUNDING"

// atlasValueRounding is the declaration of the variable, made once, on the
// verbs that own it: those that plan a schema change, `migrate apply` and
// `migrate down`. See
// [ptah.run/internal/envbool]. It is [ptah.run/internal/envbool.Retained]: the
// pinned community binary plans the conversion, applies a migration file
// without reading a Ptah check, and the server rounds the values, so the
// variable restores what that binary does, and strict mode keeps it.
var atlasValueRounding = envbool.New(atlasValueRoundingEnvVar, false, envbool.Retained)

// atlasPlanningRequests are the PTAH_* planning toggles every verb of this
// surface that plans a schema change owns: the table rebuild request, the
// CHECK scan opt-out, the value rounding request and the moved table request,
// with the compatibility policy the last one reads. Each verb resolves them
// before its first early return, so a malformed value of any fails every run
// of that verb.
type atlasPlanningRequests struct {
	rebuild, skipCheckScan, allowValueRounding, recreateMovedTables bool
	compat                                                          atlascompatpolicy.Policy
}

// resolveAtlasPlanningRequests reads the variables. Unset and a valid false
// keep the default; an empty or unparsable value is a configuration error.
func resolveAtlasPlanningRequests() (atlasPlanningRequests, error) {
	rebuild, err := atlasTableRebuildRequested()
	if err != nil {
		return atlasPlanningRequests{}, err
	}
	skipCheckScan, err := atlasCheckScan.Resolve()
	if err != nil {
		return atlasPlanningRequests{}, err
	}
	allowValueRounding, err := atlasValueRounding.Resolve()
	if err != nil {
		return atlasPlanningRequests{}, err
	}
	recreateMovedTables, err := atlasMovedTables.Resolve()
	if err != nil {
		return atlasPlanningRequests{}, err
	}
	compat, err := atlascompatpolicy.Resolve()
	if err != nil {
		return atlasPlanningRequests{}, err
	}
	return atlasPlanningRequests{
		rebuild: rebuild, skipCheckScan: skipCheckScan, allowValueRounding: allowValueRounding,
		recreateMovedTables: recreateMovedTables, compat: compat,
	}, nil
}

// applyTo returns policy with the requests in it. The words a rounding
// refusal uses to say how to ask are set whether or not the operator asked,
// because the refusal is what an operator who did not ask reads.
func (r atlasPlanningRequests) applyTo(policy atlasschema.DiffPolicy) atlasschema.DiffPolicy {
	policy = withAtlasTableRebuild(policy, r.rebuild)
	policy = withAtlasMovedTables(policy, r.recreateMovedTables, r.compat)
	policy.SkipCheckScan = r.skipCheckScan
	policy.AllowValueRounding = r.allowValueRounding
	policy.ValueRoundingRequest = atlasValueRoundingEnvVar + "=1"
	policy.HidesReorderRequest = r.compat.IsStrictCE()
	return policy
}
