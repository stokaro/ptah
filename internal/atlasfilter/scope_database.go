package atlasfilter

import (
	"cmp"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/schemaext"
	"ptah.run/internal/tableref"
)

// projectDatabase applies the schema universe and include selectors to the
// introspected database schema, mirroring projectGenerated so both comparison
// sides see one projection.
func (s *scopeSelection) projectDatabase(db *catalog.Database) (*catalog.Database, error) {
	s.stored = readNames(db.StoredNames)
	out := cloneDatabase(db)
	keptTables := make(map[tableIdentity]struct{})
	out.Tables = keep(db.Tables, func(table catalog.Table) bool {
		if !s.schemaAllowed(table.Schema) {
			return false
		}
		if !s.selectedNames(tableResourceTypes(table), s.nameCandidates(table.Schema, table.Name)...) {
			return false
		}
		keptTables[s.tableIdentity(table.Schema, table.Name)] = struct{}{}
		return true
	})
	var err error
	held := make([]heldTable, 0, len(db.Tables))
	for _, table := range db.Tables {
		held = append(held, heldTable{schema: s.effectiveSchema(table.Schema), name: table.Name})
	}
	out.FeatureObjects, out.FeatureCoverage, err = s.bindings.Select(db.FeatureObjects, db.FeatureCoverage,
		s.featureTableKept(keptTables, newFeatureTables(s.bindings, held)), s.vocabulary.independentKinds()...)
	if err != nil {
		return nil, err
	}

	features, err := s.selectOwnerFeatures(
		out.FeatureObjects, out.FeatureCoverage, databaseColumnTypeSet(out.Tables),
	)
	if err != nil {
		return nil, err
	}
	out.FeatureObjects, out.FeatureCoverage = features.objects, features.coverage
	out.Views = keep(db.Views, func(view catalog.View) bool {
		return s.selected(typeList("view"), view.Schema, view.Name)
	})
	out.UnreadViews = keep(db.UnreadViews, func(view catalog.UnreadView) bool {
		return s.selected(typeList("view"), view.Schema, view.Name)
	})
	out.MatViews = keep(db.MatViews, func(view catalog.MaterializedView) bool {
		return s.selected(typeList("materialized_view"), view.Schema, view.Name)
	})
	// An index and a trigger ride a view as they ride a table, on this side as
	// on the declared one; see [scopeSelection.projectGenerated].
	relationKept := func(schema, name string) bool {
		return s.tableKept(keptTables, schema, name) || s.viewKept(out, schema, name) || s.unreadViewKept(out, schema, name)
	}
	out.Indexes = keep(db.Indexes, func(index catalog.Index) bool {
		return relationKept(index.Schema, index.TableName)
	})
	out.Constraints = keep(db.Constraints, func(constraint catalog.Constraint) bool {
		return s.tableKept(keptTables, constraint.Schema, constraint.TableName)
	})
	out.Triggers = keepDatabaseTriggers(db.Triggers, func(trigger catalog.Trigger) bool {
		return relationKept(trigger.Schema, trigger.Table)
	})
	out.RLSPolicies = keep(db.RLSPolicies, func(policy catalog.RLSPolicy) bool {
		ref, ok := tableref.Parse(policy.Table)
		if !ok {
			return false
		}
		if ref.Qualified || s.def != "" {
			return s.tableKept(keptTables, ref.Schema, ref.Name)
		}
		return slices.ContainsFunc(out.Tables, func(t catalog.Table) bool { return t.Name == ref.Name })
	})

	out.UnmodeledObjects = keep(db.UnmodeledObjects, func(object catalog.UnmodeledObject) bool {
		return s.unmodeledKept(keptTables, object)
	})
	columnSequences := s.projectDatabaseTopLevel(db, out, keptTables, features.roles)
	s.projectDatabaseSupport(db, out)
	s.selectEngineObjects(keptTables, databaseColumnTypeSet(out.Tables), &out.FullTextCatalogs, &out.FullTextIndexes, &out.DefinedTypes, &out.Dictionaries)
	extensionSchemas, err := s.projectExtensions(&out.FeatureObjects, &out.FeatureCoverage)
	if err != nil {
		return nil, err
	}
	out.Schemas = s.keepDatabaseSchemas(db, out, slices.Concat(extensionSchemas, features.schemas))
	out.ObjectOwners, out.ObjectOwnersOutOfScope = s.projectObjectOwners(db, out, keptTables, columnSequences)
	protectSchemaContents(db, db, out, s.def, s.containerPatterns, catalog.SelectionNotIncluded)
	protectBoundTables(db, out, s.def, s.containerPatterns)
	if len(s.selectors) > 0 {
		for _, kind := range kindsNotIncluded(s.selectors) {
			for _, schema := range out.Schemas {
				blockSchemaRemoval(out, schema.Name, catalog.SelectionBlocker{Object: string(kind), Cause: catalog.SelectionKindNotIncluded})
			}
		}
	}
	return out, nil
}

// projectDatabaseTopLevel selects independently includable top-level database
// resources and their riding grants and roles, besides the views, which
// projectDatabase selects with the tables. Extensions are projected after
// support objects, when the selection knows whether a non-extension resource
// matched. It returns the sequences that are part of a column and survive the
// selection; see [scopeSelection.databaseColumnSequences].
func (s *scopeSelection) projectDatabaseTopLevel(
	db, out *catalog.Database,
	keptTables map[tableIdentity]struct{},
	featureRoles []string,
) map[tableIdentity]struct{} {
	// A YDB topic, external data source, external table, async replication
	// and transfer are feature objects; selectTopicFeatures,
	// selectExternalFeatures and selectReplicationFeatures select them.
	out.Functions = keep(db.Functions, func(function catalog.Function) bool {
		return s.selected(typeList("function"), function.Schema, function.Name)
	})
	out.Sequences = keep(db.Sequences, func(sequence catalog.Sequence) bool {
		if s.selected(typeList("sequence"), sequence.Schema, sequence.Name) {
			return true
		}
		ownerSchema, ownerTable := sequenceOwnerTable(sequence.Schema, sequence.OwnedBy)
		return s.tableKept(keptTables, ownerSchema, ownerTable)
	})
	columnSequences := s.databaseColumnSequences(db.Tables, keptTables)
	out.Grants = keep(db.Grants, func(grant catalog.Grant) bool {
		return s.databaseGrantSelected(out, keptTables, columnSequences, grant)
	})
	// A role the selection leaves out is still on the server, so it moves to
	// RolesOutOfScope; see [exclusionState.filterRoles].
	out.Roles = keep(db.Roles, func(role catalog.Role) bool {
		kept := s.selectedNames(typeList("role"), role.Name) ||
			slices.Contains(featureRoles, role.Name) || databaseGrantRoleReferenced(out.Grants, role.Name)
		if !kept {
			out.RolesOutOfScope = append(out.RolesOutOfScope, role)
		}
		return kept
	})
	return columnSequences
}

// projectDatabaseSupport retains the enums kept columns reference through a
// user-defined column type. An owner's selections keep the domains,
// composite types and ranges kept columns name.
func (s *scopeSelection) projectDatabaseSupport(db, out *catalog.Database) {
	referenced := databaseColumnTypeSet(out.Tables)
	out.Enums = keepEnumObjects(s, db.Enums, referenced,
		func(e catalog.Enum) (string, string) { return e.Schema, e.Name })
}

// projectObjectOwners keeps the ownership rows of the objects the projection
// keeps, and moves a row whose role the projection left out to the rows out of
// scope, as [exclusionState.filterObjectOwners] does for an exclusion: kept is
// the rows of db.ObjectOwners that stay, and ownerOutOfScope the rows of
// db.ObjectOwnersOutOfScope whose object stays, then the rows whose role left.
// A row of a schema, table, view, materialized view or sequence reads what the
// projection kept of that kind: a view the read holds no definition of
// included, and a sequence that is part of a kept column, which a PostgreSQL
// read lists under the column rather than among the sequences
// (columnSequences). A row of another kind stays with its schema and, under
// include selectors, where one names it, without counting as a match: an
// ownership row selects nothing to compare.
func (s *scopeSelection) projectObjectOwners(
	db, out *catalog.Database, keptTables, columnSequences map[tableIdentity]struct{},
) (kept, ownerOutOfScope []catalog.ObjectOwner) {
	objectKept := func(owner catalog.ObjectOwner) bool {
		switch strings.ToUpper(owner.Kind) {
		case descriptor.OwnerKindSchema:
			return slices.ContainsFunc(out.Schemas, func(schema catalog.Schema) bool { return schema.Name == owner.Name })
		case descriptor.OwnerKindTable:
			return s.tableKept(keptTables, owner.Schema, owner.Name)
		case descriptor.OwnerKindView, descriptor.OwnerKindMaterializedView:
			return s.viewKept(out, owner.Schema, owner.Name) || s.unreadViewKept(out, owner.Schema, owner.Name)
		case descriptor.OwnerKindSequence:
			key := s.sequenceIdentity(owner.Schema, owner.Name)
			return s.columnSequenceKept(columnSequences, owner.Schema, owner.Name) ||
				slices.ContainsFunc(out.Sequences, func(sequence catalog.Sequence) bool {
					return s.sequenceIdentity(sequence.Schema, sequence.Name) == key
				})
		}
		return s.unmodeledKept(keptTables, catalog.UnmodeledObject{Kind: owner.Kind, Schema: owner.Schema, Name: owner.Name})
	}
	left := make(map[string]bool)
	for _, role := range db.Roles {
		left[role.Name] = !slices.ContainsFunc(out.Roles, func(kept catalog.Role) bool { return kept.Name == role.Name })
	}
	for _, owner := range db.ObjectOwnersOutOfScope {
		if objectKept(owner) {
			ownerOutOfScope = append(ownerOutOfScope, owner)
		}
	}
	kept = make([]catalog.ObjectOwner, 0, len(db.ObjectOwners))
	for _, owner := range db.ObjectOwners {
		switch {
		case !objectKept(owner):
		case left[owner.Owner]:
			ownerOutOfScope = append(ownerOutOfScope, owner)
		default:
			kept = append(kept, owner)
		}
	}
	return kept, ownerOutOfScope
}

// databaseGrantSelected mirrors generatedGrantSelected for introspected
// grants. columnSequences holds the sequences that are part of a column and
// survive the selection; see [scopeSelection.databaseColumnSequences].
func (s *scopeSelection) databaseGrantSelected(
	out *catalog.Database,
	keptTables, columnSequences map[tableIdentity]struct{},
	grant catalog.Grant,
) bool {
	switch {
	case strings.EqualFold(grant.ObjectType, "DATABASE"):
		return s.selectedNames(typeList("role"), grant.Role)
	case strings.EqualFold(grant.ObjectType, "SCHEMA"):
		if !s.schemaAllowed(grant.ObjectName) {
			return false
		}
		if len(s.selectors) == 0 {
			return true
		}
		_, named := s.allowed[grant.ObjectName]
		return named
	case strings.EqualFold(grant.ObjectType, "SEQUENCE"):
		return s.grantedRelationSchemaSelected(grant.Schema) || databaseSequenceNameKept(out.Sequences, grant.Schema, grant.ObjectName) ||
			s.columnSequenceKept(columnSequences, grant.Schema, grant.ObjectName)
	case routineGrantObjectTypes[strings.ToUpper(grant.ObjectType)]:
		// A routine grant rides its routine, which the projection keeps by
		// name, every overload together.
		return s.grantedRelationSchemaSelected(grant.Schema) || slices.ContainsFunc(out.Functions, func(function catalog.Function) bool {
			return function.Schema == grant.Schema && function.Name == grant.ObjectName
		}) || ownedRoutines(out.FeatureObjects, s.def)[newOwnedRoutine(grant.Schema, grant.ObjectName, grant.Arguments, s.def)]
	case s.vocabulary.selections.OwnsGrantType(grant.ObjectType):
		return s.grantedRelationSchemaSelected(grant.Schema) || s.vocabulary.objectGrantKept(out.FeatureObjects, grant.ObjectType, grant.QualifiedTarget())
	default:
		return s.tableKept(keptTables, grant.Schema, grant.ObjectName) || s.viewKept(out, grant.Schema, grant.ObjectName) ||
			s.grantedRelationSchemaSelected(grant.Schema)
	}
}

// viewKept reports whether the projection keeps the view or materialized view
// named schema and name: a reader reports a grant on a view as a grant on a
// table, and the grant rides the view as a table's rides its table.
func (s *scopeSelection) viewKept(out *catalog.Database, schema, name string) bool {
	key := s.tableIdentity(schema, name)
	return slices.ContainsFunc(out.Views, func(view catalog.View) bool { return s.tableIdentity(view.Schema, view.Name) == key }) ||
		slices.ContainsFunc(out.MatViews, func(view catalog.MaterializedView) bool { return s.tableIdentity(view.Schema, view.Name) == key })
}

// unreadViewKept reports whether the projection keeps the view named schema
// and name among the views the read holds no definition of.
func (s *scopeSelection) unreadViewKept(out *catalog.Database, schema, name string) bool {
	key := s.tableIdentity(schema, name)
	return slices.ContainsFunc(out.UnreadViews, func(view catalog.UnreadView) bool { return s.tableIdentity(view.Schema, view.Name) == key })
}

// objectGrantKept reports whether the projection keeps the owner's object a
// grant names, such as a YDB topic: the grant rides its object.
func (v vocabulary) objectGrantKept(objects schemaext.Objects, objectType, objectName string) bool {
	ref, ok := v.selections.GrantObject(objectType, objectName)
	if !ok {
		return false
	}
	_, kept, err := objects.Get(ref)
	return err == nil && kept
}

// keepDatabaseSchemas keeps schema entries that own selected objects, so both
// sides agree on which schemas stay in the comparison.
func (s *scopeSelection) keepDatabaseSchemas(db, out *catalog.Database, supportSchemas []string) []catalog.Schema {
	owning := make(map[string]struct{})
	for _, table := range out.Tables {
		owning[s.effectiveSchema(table.Schema)] = struct{}{}
	}
	for _, sequence := range out.Sequences {
		owning[s.effectiveSchema(sequence.Schema)] = struct{}{}
	}
	for _, view := range out.Views {
		owning[s.effectiveSchema(view.Schema)] = struct{}{}
	}
	for _, view := range out.MatViews {
		owning[s.effectiveSchema(view.Schema)] = struct{}{}
	}
	for _, function := range out.Functions {
		owning[s.effectiveSchema(function.Schema)] = struct{}{}
	}
	for _, enum := range out.Enums {
		owning[s.effectiveSchema(enum.Schema)] = struct{}{}
	}
	for _, schema := range supportSchemas {
		owning[schema] = struct{}{}
	}
	return keep(db.Schemas, func(schema catalog.Schema) bool {
		if !s.schemaAllowed(schema.Name) {
			return false
		}
		if len(s.selectors) == 0 {
			return true
		}
		_, ok := owning[schema.Name]
		return ok
	})
}

func (s *scopeSelection) tableIdentity(schema, table string) tableIdentity {
	return s.tableID(schema, table).Key()
}

// tableID is [scopeSelection.tableIdentity] for a caller that also has to
// PRINT the table, which is why the two values are separate: a diagnostic
// quotes the spelling the catalog reported, and a lookup uses the value
// equality is decided on. Rendering the comparison value would put this
// package's normalization into a message about the author's schema.
func (s *scopeSelection) tableID(schema, table string) objectidentity.ID {
	return exactIdentities.TableParts(s.effectiveSchema(schema), table)
}

// unmodeledKept reports whether the selection keeps an object of a kind Ptah
// does not model, so that a report names it: a property of a table stays with
// the table, and an object of its own stays when the schema it names is in the
// selection and an include selector names it. A record of every object of a
// kind names no object, so only its schema decides, and the schema scope
// leaves an object that names no schema alone, as the exclusion does. Keeping
// one is not a match: a selection that names only an object Ptah does not
// model has still selected nothing to compare.
func (s *scopeSelection) unmodeledKept(kept map[tableIdentity]struct{}, object catalog.UnmodeledObject) bool {
	if object.Table != "" {
		return s.tableKept(kept, object.Schema, object.Table)
	}
	if object.Schema != "" && !s.schemaAllowed(object.Schema) {
		return false
	}
	if object.Name == "" || len(s.selectors) == 0 {
		return true
	}
	names := s.nameCandidates(object.Schema, object.Name)
	return slices.ContainsFunc(s.selectors, func(selector resourcePattern) bool {
		return selector.matches(cmp.Or(object.PropertyOf, object.Kind), names...)
	})
}

func (s *scopeSelection) tableKept(kept map[tableIdentity]struct{}, schema, table string) bool {
	_, ok := kept[s.tableIdentity(schema, table)]
	return ok
}

// sequenceOwnerTable resolves the owning table of an OWNED BY association.
// The association is "table.column" or "schema.table.column", as
// [tableref.Column] writes it, so a name may hold a dot; unqualified owners
// default to the sequence's own schema.
func sequenceOwnerTable(sequenceSchema, ownedBy string) (schema, table string) {
	owner, ok := tableref.ParseColumn(ownedBy)
	if !ok {
		return "", ""
	}
	return cmp.Or(owner.Schema, sequenceSchema), owner.Table
}

func databaseSequenceNameKept(sequences []catalog.Sequence, schema, name string) bool {
	name = strings.TrimSpace(name)
	if name == "" {
		return false
	}
	for _, sequence := range sequences {
		if strings.EqualFold(sequence.Name, name) &&
			(schema == "" || strings.EqualFold(sequence.Schema, schema)) {
			return true
		}
	}
	return false
}

func databaseGrantRoleReferenced(grants []catalog.Grant, role string) bool {
	for _, grant := range grants {
		if strings.EqualFold(grant.Role, role) && !grant.OwnerDefault() {
			return true
		}
	}
	return false
}

// databaseColumnTypeSet collects lowercase column type spellings of the kept
// tables, including user-defined type names, so type objects those columns
// use can be retained as dependencies.
func databaseColumnTypeSet(tables []catalog.Table) map[string]struct{} {
	types := make(map[string]struct{})
	for _, table := range tables {
		for _, column := range table.Columns {
			if normalized := normalizeTypeReference(column.DataType); normalized != "" {
				types[normalized] = struct{}{}
			}
			if ref, ok := databaseEnumColumnRef(column); ok {
				types[normalizeTypeReference(ref)] = struct{}{}
			}
			// A column declared with a domain reports the domain's base
			// type in data_type and udt_name alike; only domain_name names
			// the domain. Reading the other two alone left the domain out of
			// a selection that kept its column, and a scoped comparison then
			// planned CREATE DOMAIN for a domain the database holds.
			if domain := strings.TrimSpace(column.DomainName); domain != "" {
				types[normalizeTypeReference(domain)] = struct{}{}
				if schema := strings.TrimSpace(column.DomainSchema); schema != "" {
					types[normalizeTypeReference(schema+"."+domain)] = struct{}{}
				}
			}
		}
	}
	return types
}

// databaseEnumColumnRef resolves the user-defined type a column references,
// mirroring how introspected schemas mark enum and domain usage.
func databaseEnumColumnRef(column catalog.Column) (string, bool) {
	if column.UDTName == "" {
		return "", false
	}
	switch strings.ToUpper(column.DataType) {
	case "USER-DEFINED", "":
		return column.UDTName, true
	case "ARRAY":
		ref := strings.TrimPrefix(column.UDTName, "_")
		return ref, ref != ""
	default:
		return column.UDTName, true
	}
}
