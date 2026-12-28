package schemadiff

import (
	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/tableidentity"
	"ptah.run/migration/schemadiff/internal/compare"
)

// suppressScopedAway removes from the current schema every object a scope kept
// out of the desired one.
//
// The projection alone is only half the guarantee. It removes the declaration,
// and the database is left still holding the object, so the comparison reads it
// as present in the target and absent from the declaration -- which is exactly
// the shape of a drop. A function declared `dialects="mysql"` that already
// exists in a PostgreSQL target lands in FunctionsRemoved, and `schema apply`
// plans a DROP FUNCTION for an object the feature promised not to compare.
//
// The scope says the declaration does not describe that target. It does not say
// the target should not have the object. So an object outside the scope is not
// compared in either direction, and an object no declaration mentions at all is
// still an ordinary removal -- which is what keeps this from being read as
// "never drop anything".
//
// A feature object is matched by its identity, bound to the target's
// identifiers on both sides first, because that is how the comparison pairs a
// declared object with an observed one: a policy declared on `orders` in a
// source that left the schema out matches the one the read found in the
// connection's default schema.
//
// The current schema is cloned rather than filtered in place. Callers hand over
// a snapshot they may still be holding, and a comparison is not entitled to
// edit it.
func suppressScopedAway(current *catalog.Database, all *schemamodel.Database, omitted []schemamodel.ScopedObject, target schemaext.TargetSelection, semantics identifier.Semantics) *catalog.Database {
	if current == nil || len(omitted) == 0 {
		return current
	}

	filtered := compare.InTargetScope(current, all, target, semantics)
	filtered.FeatureObjects = keepUnscopedObjects(current, omitted, target.Name(), semantics)
	return &filtered
}

// keepUnscopedObjects returns the current feature objects no scoped-away
// declaration names, matched by bound identity.
func keepUnscopedObjects(current *catalog.Database, omitted []schemamodel.ScopedObject, target string, semantics identifier.Semantics) schemaext.Objects {
	scopedAway := make(map[objectidentity.Key]bool)
	for _, object := range omitted {
		if object.Ref.Kind != "" {
			scopedAway[tableidentity.BindRef(object.Ref, target, semantics).Key()] = true
		}
	}
	if len(scopedAway) == 0 {
		return current.FeatureObjects
	}
	return current.FeatureObjects.Select(func(ref objectidentity.ID) bool {
		return !scopedAway[tableidentity.BindRef(ref, target, semantics).Key()]
	})
}
