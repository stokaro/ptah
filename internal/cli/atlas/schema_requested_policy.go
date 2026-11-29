package atlas

import (
	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/schemafile"
)

// atlasUnrequestedSchemas is what an HCL desired state's `schema` block outside
// --schema does on a compatibility verb that plans from the document: schema
// apply, schema diff and migrate diff. Strict mode refuses it, as the pinned
// community binary does. The default narrows the document to the selection,
// which is a capability Ptah keeps on every engine.
func atlasUnrequestedSchemas(policy atlascompatpolicy.Policy) schemafile.UnrequestedSchemaPolicy {
	if policy.IsStrictCE() {
		return schemafile.RefuseUnrequestedSchemas
	}
	return schemafile.NarrowToRequestedSchemas
}

// atlasInspectUnrequestedSchemas is the same choice for schema inspect, which
// describes the document by reading it back from the dev database. On an
// engine with a single namespace that read describes the namespace whatever
// --schema names, so the default refuses there rather than ignore the
// selection, and narrows elsewhere.
func atlasInspectUnrequestedSchemas(policy atlascompatpolicy.Policy) schemafile.UnrequestedSchemaPolicy {
	if policy.IsStrictCE() {
		return schemafile.RefuseUnrequestedSchemas
	}
	return schemafile.RefuseUnnarrowableSchemas
}
