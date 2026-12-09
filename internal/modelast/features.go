package modelast

import (
	"fmt"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemacapture"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/routineidentity"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/tableref"
)

// validateFeatureLowering accounts for feature state before the first node is
// visited. Table facets and named children travel on their CREATE TABLE, index
// facets on their index node, the facets of a constraint and of a primary key
// declared on its table on their constraint node, and materialized view facets
// on their CREATE MATERIALIZED VIEW, where the selected renderer consumes or
// refuses them. Other placements need a selected owner lowering service;
// dropping them would leave a successful AST that no downstream renderer can
// refuse.
//
// A setting attached to a table, index or materialized view that the source
// could not capture, such as a refresh schedule whose stored clause a reader
// could not read, does not stop the lowering: the object is still lowered, and
// the returned notes say what its statement does not carry. An object the
// source could not describe and so does not declare, such as a CockroachDB
// default privilege set FOR ALL ROLES, does not stop it either: there is no
// object to lower, and a note says no statement creates it.
func validateFeatureLowering(database schemamodel.Database, dialect string) ([]ast.Node, error) {
	notes, err := validateLoweringCoverage(database.FeatureCoverage, database.FeatureObjects)
	if err != nil {
		return nil, err
	}
	if err := validateFacetLowering(&database, dialect); err != nil {
		return nil, err
	}
	if err := schemaprep.ValidateFeatureParents(&database, dialect); err != nil {
		return nil, err
	}
	for _, ref := range database.FeatureObjects.Refs() {
		if database.FeatureCoverage.Lookup(schemaext.Kind(ref.Kind), ref).State == schemaext.Absent {
			return nil, fmt.Errorf("%w: declared feature object %s is marked absent", schemaext.ErrInvalidValue, ref)
		}
	}
	return notes, nil
}

func validateFacetLowering(database *schemamodel.Database, dialect string) error {
	builder := objectidentity.NewBuilder(identifier.ForDialect(dialect))
	owners := make(map[*schemaext.Facets]objectidentity.ID, len(database.Tables)+len(database.Indexes))
	for i := range database.Tables {
		table := &database.Tables[i]
		owners[&table.Facets] = builder.TableParts(table.Schema, table.Name)
	}
	for i, owner := range database.IndexOwners() {
		if ref, valid := tableref.Parse(owner); valid {
			owners[&database.Indexes[i].Facets] = builder.IndexParts(ref.Schema, ref.Name, database.Indexes[i].Name)
		}
	}
	for i := range database.MaterializedViews {
		view := &database.MaterializedViews[i]
		owners[&view.Facets] = builder.SchemaScoped(objectidentity.KindMatView, view.Name)
	}
	// A routine's settings travel on its CREATE node, which its owner's
	// renderer writes them on.
	for i := range database.Functions {
		function := &database.Functions[i]
		owners[&function.Facets] = routineidentity.Subject(builder, function.Kind, function.Name, function.Parameters)
	}
	// A role's settings travel on its CREATE ROLE node, after which its
	// owner's renderer writes them.
	for i := range database.Roles {
		owners[&database.Roles[i].Facets] = builder.Role(database.Roles[i].Name)
	}
	// A column's settings are lowered with the column definition that holds
	// them, so a field is an owner where it belongs to a declared table.
	tables := make(map[string]*schemamodel.Table, len(database.Tables))
	for i := range database.Tables {
		tables[database.Tables[i].StructName] = &database.Tables[i]
	}
	for i := range database.Fields {
		field := &database.Fields[i]
		if table, found := tables[field.StructName]; found {
			owners[&field.Facets] = builder.ColumnParts(table.Schema, table.Name, field.Name)
		}
	}
	addKeyOwners(owners, database, builder)
	for _, facets := range database.FacetSlots() {
		if facets.IsZero() {
			continue
		}
		subject, supported := owners[facets]
		if !supported {
			return fmt.Errorf("%w: no schema-to-AST lowering for feature facet %q", ptaherr.ErrUnsupportedFeature, facets.DeclaredKinds()[0])
		}
		for _, kind := range facets.Kinds() {
			if database.FeatureCoverage.Lookup(kind, subject).State == schemaext.Absent {
				return fmt.Errorf("%w: declared feature facet %q on %s is marked absent", schemaext.ErrInvalidValue, kind, subject)
			}
		}
	}
	return nil
}

// addKeyOwners adds the facet owners that travel on constraint nodes. A
// primary key's settings travel on the table constraint the key is lowered
// to, which a key needs a table-level spelling for: the column spelling has
// nowhere to carry them. A constraint's travel on its node.
func addKeyOwners(owners map[*schemaext.Facets]objectidentity.ID, database *schemamodel.Database, builder objectidentity.Builder) {
	for i := range database.Tables {
		table := &database.Tables[i]
		if len(table.PrimaryKey) > 0 || len(table.PrimaryKeyParts) > 0 {
			owners[&table.PrimaryKeyFacets] = builder.PrimaryKeyParts(table.Schema, table.Name)
		}
		for j := range database.Constraints {
			constraint := &database.Constraints[j]
			if !schemacapture.Owns(*table, *constraint) {
				continue
			}
			owners[&constraint.Facets] = builder.ConstraintParts(table.Schema, table.Name, constraint.Name)
			if strings.EqualFold(strings.TrimSpace(constraint.Type), "PRIMARY KEY") {
				owners[&constraint.Facets] = builder.PrimaryKeyParts(table.Schema, table.Name)
			}
		}
	}
}

func validateLoweringCoverage(coverage schemaext.Coverage, objects schemaext.Objects) ([]ast.Node, error) {
	if !coverage.IsZero() && coverage.Representation() != schemaext.Desired {
		return nil, fmt.Errorf("%w: schema-to-AST requires desired feature coverage", schemaext.ErrInvalidValue)
	}
	// Knowledge is not an executable object. Complete and absent claims can
	// accompany declarations without creating DDL. Default requests and known
	// representation loss require owner interpretation before this boundary,
	// except a setting of one owner the source could not capture: the owner
	// is lowered without it, and a note says so.
	held, err := heldKinds(coverage, objects)
	if err != nil {
		return nil, err
	}
	for _, record := range coverage.KindRecords() {
		knowledge := record.Knowledge.Unscoped()
		if knowledge.State == schemaext.Unrepresentable && !held[record.Model.Kind] {
			// The source describes no object of the kind and names no subject
			// of it it could not describe, yet calls the whole kind
			// unrepresentable: the database cannot hold the kind at all, as a
			// ClickHouse server before 24.11 holds no workload entity. There
			// is nothing to declare, and lowering fails every read of such a
			// server without this.
			continue
		}
		if err := validateLoweringKnowledge(record.Model.Kind, knowledge); err != nil {
			return nil, err
		}
	}
	declared := make(map[objectidentity.Key]bool, objects.Len())
	for _, ref := range objects.Refs() {
		declared[ref.Key()] = true
	}
	var notes []ast.Node
	for _, record := range coverage.SubjectRecords() {
		if note := uncapturedSetting(record); note != nil {
			notes = append(notes, note)
			continue
		}
		if note := undescribedObject(record, declared); note != nil {
			notes = append(notes, note)
			continue
		}
		if err := validateLoweringKnowledge(record.Kind, record.Knowledge); err != nil {
			return nil, err
		}
	}
	return notes, nil
}

// heldKinds reports the kinds the lowered state holds something of: an
// object, or a subject the source records knowledge of.
func heldKinds(coverage schemaext.Coverage, objects schemaext.Objects) (map[schemaext.Kind]bool, error) {
	all, err := objects.All()
	if err != nil {
		return nil, err
	}
	held := make(map[schemaext.Kind]bool, len(all))
	for _, object := range all {
		held[object.Value.Kind()] = true
	}
	for _, record := range coverage.SubjectRecords() {
		held[record.Kind] = true
	}
	return held, nil
}

// uncapturedSetting is the note for a table, index or materialized view whose
// attached setting the source could not capture, or nil for any other
// record.
func uncapturedSetting(record schemaext.SubjectCoverage) ast.Node {
	switch record.Subject.Kind {
	case objectidentity.KindTable, objectidentity.KindIndex, objectidentity.KindMatView:
	default:
		return nil
	}
	if record.Knowledge.State != schemaext.Unrepresentable && record.Knowledge.State != schemaext.Uninspected {
		return nil
	}
	name := record.Subject.Name.Source
	if record.Subject.Schema.Source != "" {
		name = record.Subject.Schema.Source + "." + name
	}
	return ast.NewComment(fmt.Sprintf("%s %s: %s was not captured (%s), and its statement does not carry it",
		record.Subject.Kind, name, record.Kind, record.Knowledge.Reason))
}

// undescribedObject is the note for an object the source met and could not
// describe, which it therefore does not declare, or nil for any other record.
// A declared object with that knowledge still needs its owner's lowering.
func undescribedObject(record schemaext.SubjectCoverage, declared map[objectidentity.Key]bool) ast.Node {
	if record.Knowledge.State != schemaext.Unrepresentable || declared[record.Subject.Key()] {
		return nil
	}
	return ast.NewComment(fmt.Sprintf("%s was not described (%s), and no statement creates it", record.Subject, record.Knowledge.Reason))
}

func validateLoweringKnowledge(kind schemaext.Kind, knowledge schemaext.Knowledge) error {
	if knowledge.State == schemaext.Defaulted || knowledge.State == schemaext.Unrepresentable {
		return fmt.Errorf("%w: feature %q requires owner lowering for %q knowledge", ptaherr.ErrUnsupportedFeature, kind, knowledge.State)
	}
	return nil
}
