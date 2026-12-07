package atlas

import (
	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/envbool"
)

// atlasMovedTablesEnvVar asks the verbs of this surface that plan a schema
// change to plan a table declared in another schema than the one the
// database holds it in, under the same name, as a drop of the held table and
// a creation of the declared one. Without it the planner refuses such a plan,
// because the rows of the dropped table would be lost, and names the
// statement that moves the table. Native commands ask with
// --recreate-moved-tables; this surface takes no flag the pinned binary
// lacks, so it reads a variable instead.
const atlasMovedTablesEnvVar = "PTAH_RECREATE_MOVED_TABLES"

// atlasMovedTables is the declaration of the variable, made once, on the
// verbs that own it. See [ptah.run/internal/envbool]. It is
// [ptah.run/internal/envbool.Retained]: the pinned community binary plans a
// table whose schema changed as a drop and a create, so the variable restores
// what that binary does, and strict mode keeps it.
var atlasMovedTables = envbool.New(atlasMovedTablesEnvVar, false, envbool.Retained)

// withAtlasMovedTables returns policy with this surface's request for moved
// tables in it, and the words the refusal uses to say how to ask, which are
// set whether or not the operator asked.
//
// Strict mode asks for the drop and the create whatever the variable says.
// It is the policy of reference and conformance runs, which compare this
// surface's plans with the pinned binary's on disposable databases, and that
// binary plans the drop and the create. The default surface keeps the
// refusal: it plans for databases whose rows matter.
func withAtlasMovedTables(policy atlasschema.DiffPolicy, requested bool, compat atlascompatpolicy.Policy) atlasschema.DiffPolicy {
	policy.RecreateMovedTables = requested || compat.IsStrictCE()
	policy.MovedTablesRequest = atlasMovedTablesEnvVar + "=1"
	return policy
}
