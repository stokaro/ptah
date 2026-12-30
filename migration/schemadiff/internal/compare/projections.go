package compare

import (
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/chcolumn"
)

// A file without projections leaves them to the server. Declaring a set,
// including an explicit empty one, gives the file ownership of that set.
func compareProjections(change *difftypes.TableDiff, diff *difftypes.SchemaDiff, desired schemamodel.Table, held catalog.Table, builder objectidentity.Builder) {
	if len(desired.Projections) == 0 && !desired.ProjectionsStated {
		for _, projection := range held.Projections {
			diff.UnmanagedFeatures = append(diff.UnmanagedFeatures, schemaext.UnmanagedObject{
				Subject: builder.TablePartsVerbatim(held.Schema, held.Name), Label: "table", Reason: "projection " + projection.Name + " is kept because the table declares no projections",
			})
		}
		return
	}
	current := make(map[string]schemaext.TableProjection)
	for _, p := range held.Projections {
		current[p.Name] = schemaext.TableProjection(p)
	}
	for _, p := range desired.Projections {
		prior, ok := current[p.Name]
		if ok && chcolumn.SameProjection(prior.Definition, p.Definition) {
			diff.Matched.Projections++
			delete(current, p.Name)
			continue
		}
		change.ProjectionsAdded = append(change.ProjectionsAdded, p)
	}
	for _, p := range current {
		change.ProjectionsRemoved = append(change.ProjectionsRemoved, p)
	}
	byName := func(a, b schemaext.TableProjection) int { return strings.Compare(a.Name, b.Name) }
	slices.SortFunc(change.ProjectionsRemoved, byName)
	slices.SortFunc(change.ProjectionsAdded, byName)
}
