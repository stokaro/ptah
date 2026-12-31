package atlasfilter

import (
	"context"
	"maps"
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/core/selectext"
	"ptah.run/internal/featureselect"
)

// vocabulary is what a selector may name in one run: the common types and
// fields this package knows, and the owners' selector types and the fields
// an exclusion may subtract from their objects.
type vocabulary struct {
	selections selectext.Set
}

// includeSelectable reports whether an --include selector may name a type: a
// common top-level type, or an owner's.
func (v vocabulary) includeSelectable() map[string]struct{} {
	selectable := maps.Clone(includeSelectableTypes)
	for _, selection := range v.selections.Selections() {
		for _, selectorType := range selection.Types() {
			selectable[selectorType] = struct{}{}
		}
	}
	return selectable
}

// fields returns the fields an exclusion may subtract from an object of a
// type: a common type's, or the fields an owner's selection names.
func (v vocabulary) fields(resourceType string) []string {
	if fields, common := excludeFieldSelectors[resourceType]; common {
		return slices.Sorted(maps.Keys(fields))
	}
	if selections := v.selections.ForType(resourceType); len(selections) > 0 {
		return selections[0].Fields
	}
	return nil
}

// independentKinds are the owners' kinds selected by their own descriptors. The tables one of them binds decide only whether a scope splits it;
// see [featureselect.Bindings.Select].
func (v vocabulary) independentKinds() []schemaext.Kind {
	selections := v.selections.Selections()
	kinds := make([]schemaext.Kind, 0, len(selections))
	for _, selection := range selections {
		kinds = append(kinds, selection.Kind)
	}
	return kinds
}

// ownerContext is the context the owners compute a scope in. The filters
// take no context yet; the owners compute in process.
func ownerContext() context.Context {
	return context.Background()
}

// filterOwnerFeatures drops the owners' objects that an exclusion selector
// names under their type, and those whose schema is excluded, on both sides
// of a comparison. An object whose name is a relation's excludes a table of
// its name with it. A database-wide name is matched alone, and no schema
// exclusion reaches it. An object of a table is named through its table; see
// [exclusionState.ownerNameCandidates].
func (s *exclusionState) filterOwnerFeatures(objects schemaext.Objects, coverage schemaext.Coverage) (schemaext.Objects, schemaext.Coverage, error) {
	for _, selection := range s.vocabulary.selections.Selections() {
		if selection.Naming == selectext.SchemaWide {
			continue
		}
		objects, coverage = selectNamedFeatures(objects, coverage, selection.Kind, func(ref objectidentity.ID, schema, name string) bool {
			named := s.matchesAny(selection.Types(), s.ownerNameCandidates(selection, ref)...)
			switch {
			case featureselect.OfTable(ref):
				return !named && !s.schemaExcluded(schema)
			case selection.ByNameAlone(schema):
				return !named
			case named || s.schemaExcluded(schema):
				if selection.Relation {
					s.excludeTable(schema, s.stored.bare(name))
				}
				return false
			default:
				return true
			}
		})
	}
	return s.excludeSchemaWideFeatures(objects, coverage)
}

// ownerNameCandidates returns the names an exclusion selector may match for
// ref, an object of selection's kind.
//
// An object of a table, such as a row-security policy, is named through its
// table, as an index is: "table.object", and "schema.table.object" in the
// table's schema or the default one. PostgreSQL scopes a policy's name to its
// table, so `notes.p` and `other.p` are two policies. Offered the policy's
// name with only its schema, `public.p[type=policy]` would take both, and no
// selector could name one of them. A whole-kind selector still reaches every
// such object, since a glob's `*` spans the dots: `*[type=policy]`,
// `*.*[type=policy]` and `public.*[type=policy]` keep the meaning the Atlas
// documentation gives them.
//
// Any other object is named in its schema, or by its name alone where the
// selection reads it so.
func (s *exclusionState) ownerNameCandidates(selection selectext.Selection, ref objectidentity.ID) []string {
	schema, name := ref.Schema.Authored(), ref.Name.Source
	switch {
	case featureselect.OfTable(ref):
		return s.childNameCandidates(schema, ref.Parent.Source, name)
	case selection.ByNameAlone(schema):
		return distinctNames(name, catalog.QualifyTableName("", name))
	default:
		return s.nameCandidates(schema, name)
	}
}

// noteOwnedObjectSelectors asks the patterns whether they name an owner's
// object of a table another selector already removed. It records matches and
// nothing else: [featureselect.Bindings.Select] takes such an object out with
// its table before [exclusionState.filterOwnerFeatures] could ask, so without
// this `--exclude notes --exclude 'notes.p[type=policy]'` reports the second
// selector as naming nothing, which `schema apply` refuses. It is
// [exclusionState.noteColumnSelectors] for the owners' objects.
func (s *exclusionState) noteOwnedObjectSelectors(objects schemaext.Objects) {
	for _, selection := range s.vocabulary.selections.Selections() {
		if selection.Naming == selectext.SchemaWide {
			continue
		}
		for _, ref := range objects.Refs() {
			if ref.Kind == objectidentity.Kind(selection.Kind) && featureselect.OfTable(ref) &&
				s.tableExcluded(ref.Schema.Authored(), ref.Parent.Source) {
				s.matchesAny(selection.Types(), s.ownerNameCandidates(selection, ref)...)
			}
		}
	}
}

// clearOwnerFields subtracts the fields an exclusion's field selectors name
// from the owners' objects it kept, through one call to the owners.
func (s *exclusionState) clearOwnerFields(objects schemaext.Objects) (schemaext.Objects, error) {
	var clears []selectext.Clear
	for _, selection := range s.vocabulary.selections.Selections() {
		if len(selection.Fields) == 0 {
			continue
		}
		for _, ref := range objects.Refs() {
			if ref.Kind != objectidentity.Kind(selection.Kind) {
				continue
			}
			names := s.ownerNameCandidates(selection, ref)
			for _, field := range selection.Fields {
				if s.matchesAnyField(selection.Types(), field, names...) {
					clears = append(clears, selectext.Clear{Object: ref, Field: field})
				}
			}
		}
	}
	if len(clears) == 0 {
		return objects, nil
	}
	result, err := s.vocabulary.selections.SelectObjects(ownerContext(), selectext.Request{Kept: objects, Clears: clears})
	if err != nil {
		return schemaext.Objects{}, err
	}
	for _, object := range result.Cleared {
		if objects, err = objects.Replace(object); err != nil {
			return schemaext.Objects{}, err
		}
	}
	return objects, nil
}

// selectOwnerFeatures keeps the owners' objects that the scope's selectors
// name under their type, in the schema universe, and the objects the kept
// ones require (see [scopeSelection.requiredObjects]): a resource pool a kept
// classifier routes to. It keeps as well an owner's type a kept column
// names, as the common types are kept; referenced holds the kept columns'
// type names. A required or referenced object comes back only when the side
// holds it, with its knowledge. It records in s.required each object it kept
// for a requirement alone, which [SelectionReport.Required] reports.
//
// The caller runs [featureselect.Bindings.Select] on objects first. That call
// decides an object of a table and an object attached to tables, and this
// function keeps every such object it is given.
func (s *scopeSelection) selectOwnerFeatures(
	objects schemaext.Objects, coverage schemaext.Coverage, referenced map[string]struct{},
) (featureSelection, error) {
	projection, err := s.selectSchemaWideFeatures(objects, coverage)
	if err != nil {
		return featureSelection{}, err
	}
	objects, coverage = projection.objects, projection.coverage
	originalObjects, originalCoverage := objects, coverage
	selections := s.vocabulary.selections.Selections()
	for _, selection := range selections {
		if selection.Naming == selectext.SchemaWide {
			continue
		}
		objects, coverage = selectNamedFeatures(objects, coverage, selection.Kind, func(ref objectidentity.ID, schema, name string) bool {
			switch {
			case s.bindings.Attached(ref), featureselect.OfTable(ref):
				// A scope keeps an object attached to a table, or one of a
				// table such as a policy, with that table, which the
				// bindings have decided already. An include names a table's
				// child only through the table: the parser refuses the
				// child's type, and the child's own name matching nothing
				// would leave it out of a table the selection keeps.
				return true
			case selection.ByNameAlone(schema):
				return s.selectedNames(selection.Types(), name)
			default:
				return s.selected(selection.Types(), schema, name)
			}
		})
	}
	if len(selections) == 0 {
		return featureSelection{objects: objects, coverage: coverage, roles: projection.roles, schemas: projection.schemas}, nil
	}
	requirements, err := s.requiredObjects(objects)
	if err != nil {
		return featureSelection{}, err
	}
	required, err := referencedTypes(originalObjects, referenced)
	if err != nil {
		return featureSelection{}, err
	}
	for key := range requirements {
		required[key] = true
	}
	if len(required) == 0 {
		return featureSelection{objects: objects, coverage: coverage, roles: projection.roles, schemas: projection.schemas}, nil
	}
	kept := make(map[objectidentity.Key]bool)
	for _, ref := range objects.Refs() {
		kept[ref.Key()] = true
	}
	for _, record := range coverage.SubjectRecords() {
		kept[record.Subject.Key()] = true
	}
	owned := make(map[objectidentity.Kind]bool, len(selections))
	for _, selection := range selections {
		owned[objectidentity.Kind(selection.Kind)] = true
	}
	keep := func(ref objectidentity.ID) bool {
		return !owned[ref.Kind] || kept[ref.Key()] || required[ref.Key()]
	}
	selected := featureSelection{objects: originalObjects.Select(keep), coverage: originalCoverage.SelectSubjects(keep), roles: projection.roles, schemas: projection.schemas}
	s.recordRequired(selected, requirements, kept)
	return selected, nil
}

// requiredObjects are the objects the owners require for kept, the objects
// a scope keeps though no selector names them. A comparison that decided its
// requirements ([Scope.Requirements]) supplies them, the same for both of its
// sides; otherwise the owners name them in one call, for this side's kept
// objects alone.
func (s *scopeSelection) requiredObjects(kept schemaext.Objects) (map[objectidentity.Key]bool, error) {
	if s.requirements.decided {
		return maps.Clone(s.requirements.keys), nil
	}
	result, err := s.vocabulary.selections.SelectObjects(ownerContext(), selectext.Request{Kept: kept})
	if err != nil {
		return nil, err
	}
	required := make(map[objectidentity.Key]bool, len(result.Requires))
	for _, ref := range result.Requires {
		required[ref.Key()] = true
	}
	return required, nil
}

// recordRequired adds to s.required each object of selected that a
// requirement alone kept: one requirements names, which no selector kept.
func (s *scopeSelection) recordRequired(selected featureSelection, requirements, kept map[objectidentity.Key]bool) {
	if len(requirements) == 0 {
		return
	}
	recorded := make(map[objectidentity.Key]bool)
	record := func(ref objectidentity.ID) {
		key := ref.Key()
		if requirements[key] && !kept[key] && !recorded[key] {
			recorded[key] = true
			s.required = append(s.required, ref)
		}
	}
	for _, ref := range selected.objects.Refs() {
		record(ref)
	}
	for _, subject := range selected.coverage.SubjectRecords() {
		record(subject.Subject)
	}
}

// selectNamedFeatures keeps the objects of kind keepNode keeps, with their
// knowledge, and every object of another kind. Table selection does not
// remove them. keepNode receives the schema the source wrote, so an unqualified object is
// resolved under the filter's own default schema rather than under the one
// its identity was built with.
func selectNamedFeatures(
	objects schemaext.Objects, coverage schemaext.Coverage, kind schemaext.Kind, keepNode func(ref objectidentity.ID, schema, name string) bool,
) (schemaext.Objects, schemaext.Coverage) {
	keep := func(ref objectidentity.ID) bool {
		return ref.Kind != objectidentity.Kind(kind) || keepNode(ref, ref.Schema.Authored(), ref.Name.Source)
	}
	return objects.Select(keep), coverage.SelectSubjects(keep)
}

// referencedTypes names the objects that define a type a kept column names,
// read through [schemaext.TypeDefiner] so the filter imports no owner.
func referencedTypes(objects schemaext.Objects, referenced map[string]struct{}) (map[objectidentity.Key]bool, error) {
	all, err := objects.All()
	if err != nil {
		return nil, err
	}
	keys := make(map[objectidentity.Key]bool)
	for _, object := range all {
		definer, ok := object.Value.(schemaext.TypeDefiner)
		if !ok {
			continue
		}
		defined := definer.DefinedType(object.Ref)
		if typeNameReferenced(referenced, defined.ID.Schema.Authored(), defined.ID.Name.Source) {
			keys[object.Ref.Key()] = true
		}
	}
	return keys, nil
}

// definedTypeLabels name a common type kind the way a scope's refusal does.
var definedTypeLabels = map[objectidentity.Kind]string{
	objectidentity.KindDomain:    "domain",
	objectidentity.KindComposite: "composite type",
	objectidentity.KindRange:     "range type",
}

// reportDroppedOwnerTypes asks report about every owner's type original
// defines that final no longer holds, under the label of its common kind.
func reportDroppedOwnerTypes(original, final schemaext.Objects, report func(kind, schema, name string)) {
	held := make(map[objectidentity.Key]bool)
	for _, ref := range final.Refs() {
		held[ref.Key()] = true
	}
	all, err := original.All()
	if err != nil {
		return
	}
	for _, object := range all {
		definer, ok := object.Value.(schemaext.TypeDefiner)
		if !ok || held[object.Ref.Key()] {
			continue
		}
		defined := definer.DefinedType(object.Ref)
		if label, known := definedTypeLabels[defined.ID.Kind]; known {
			report(label, defined.ID.Schema.Authored(), defined.ID.Name.Source)
		}
	}
}
