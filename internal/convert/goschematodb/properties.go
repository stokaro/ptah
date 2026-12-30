package goschematodb

import (
	"context"
	"fmt"
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemapreparation"
	"ptah.run/core/schemaprojection"
	"ptah.run/core/schemaproperties"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/tablemembers"
)

// Runtime selects source decoding, CREATE prediction, desired lowering and
// representation conversion together. Document projection never selects a
// built-in provider.
type Runtime interface {
	schemaext.ConversionRuntime
	schemaprojection.TableCreationService
	schemaprojection.ReadBackRuntime
	schemaproperties.Runtime
	schemapreparation.Lowering
	schemapreparation.Service
}

// A current-side document describes the table its CREATE would produce. Resolve
// its source properties under creation rules before projecting that state.
// This is a prediction from a document, not evidence that a table was inspected.
func prepareSourceTables(ctx context.Context, source *schemamodel.Database, target string, runtime Runtime) (*schemamodel.Database, []schemaprojection.TableCreation, error) {
	databases, prepared, err := prepareSourceTableSets(ctx, []*schemamodel.Database{source}, target, runtime, ServerFacts{})
	if err != nil {
		return nil, nil, err
	}
	return databases[0], prepared[0], nil
}

// prepareSourceTableSets prepares each document as [prepareSourceTables]
// prepares it alone, with one creation projection for the tables of all of
// them, predicted from facts and the target descriptor's static table where
// facts names none. It returns the prepared documents and the predicted
// creations of each document's tables, in input order.
func prepareSourceTableSets(
	ctx context.Context,
	sources []*schemamodel.Database,
	target string,
	runtime Runtime,
	facts ServerFacts,
) ([]*schemamodel.Database, [][]schemaprojection.TableCreation, error) {
	if err := schemaext.RequireRuntime(ctx, runtime); err != nil {
		return nil, nil, err
	}
	selected, err := runtime.ResolveTarget(target)
	if err != nil {
		return nil, nil, err
	}
	semantics := identifier.ForDialect(selected.Name())
	identities := objectidentity.NewBuilder(semantics)
	facts = withDescriptorDefaults(facts, selected.Name())
	request := schemaprojection.TableCreationRequest{
		Target: selected.Name(), Identifiers: semantics, Capabilities: capability.ForDialect(selected.Name()),
		CharsetDefaultCollations: facts.CharsetDefaultCollations, CharsetAliases: facts.CharsetAliases,
	}
	databases := make([]*schemamodel.Database, len(sources))
	for i, source := range sources {
		scoped, err := schemamodel.ScopeToTarget(source, selected)
		if err != nil {
			return nil, nil, err
		}
		// The creation projection keys each named constraint's facets by its
		// table and name, so two CHECKs of one name in one table reach it as
		// one owner declared twice. Refused here, the pair is reported as the
		// server reports it; two tables are left to a caller that knows the
		// server's dialect.
		if err := schemaprep.ValidateCheckNamesWithinTables(scoped, selected.Name()); err != nil {
			return nil, nil, err
		}
		// Decoding copies tables and indexes. Constraint facet destinations also
		// need their own slice before computed values are assigned.
		database, err := schemaproperties.Decode(ctx, scoped, selected.Name(), runtime)
		if err != nil {
			return nil, nil, err
		}
		database.Constraints = slices.Clone(database.Constraints)
		// No server says how it stores a Nested column, so it is described as a
		// server with its default settings stores it, before the creation of the
		// table says which columns its key holds. The desired side of a
		// comparison then reads its own column in the same parts.
		database = schemaprep.NestedColumnsApart(database, selected.Name(), nil)
		members := tablemembers.New(database, semantics)
		for _, table := range database.Tables {
			request.Tables = append(request.Tables, schemaprojection.TableCreationInput{
				Subject: identities.TableParts(table.Schema, table.Name), Declaration: members.Declare(table),
			})
		}
		databases[i] = database
	}
	result, err := runtime.ProjectTableCreations(ctx, request.Clone())
	if err != nil {
		return nil, nil, err
	}
	projection, err := schemaprojection.AcceptTableCreations(request, result)
	if err != nil {
		return nil, nil, err
	}
	prepared := make([][]schemaprojection.TableCreation, len(databases))
	offset := 0
	for i, database := range databases {
		end := offset + len(database.Tables)
		tables := projection.Tables[offset:end:end]
		offset = end
		slots, err := creationFacetSlots(database, semantics)
		if err != nil {
			return nil, nil, err
		}
		if err := applyCreationFacets(slots, tables, selected.Name()); err != nil {
			return nil, nil, err
		}
		database.FeatureCoverage, err = projectedFacetCoverage(database.FeatureCoverage, slots, runtime.Codecs())
		if err != nil {
			return nil, nil, err
		}
		prepared[i] = tables
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	return databases, prepared, nil
}

// An unenrolled declaration gains knowledge only for successfully projected
// values. Explicit source limitations are retained even when a value is present.
func projectedFacetCoverage(source schemaext.Coverage, slots []creationFacetSlot, registry schemaext.Registry) (schemaext.Coverage, error) {
	kinds := source.KindRecords()
	subjects := source.SubjectRecords()
	enrolled := make(map[schemaext.Kind]bool)
	added := make(map[schemaext.Kind]bool)
	definitions := make(map[schemaext.Kind]schemaext.CodecIdentity)
	for _, record := range kinds {
		enrolled[record.Model.Kind] = true
	}
	for _, definition := range registry.Definitions() {
		if definition.Representation == schemaext.Desired {
			definitions[definition.Kind] = definition
		}
	}
	for _, slot := range slots {
		for _, kind := range slot.values.Kinds() {
			if enrolled[kind] {
				continue
			}
			model, found := definitions[kind]
			if !found {
				return schemaext.Coverage{}, fmt.Errorf("%w: projected facet %q", schemaext.ErrUnknownCodec, kind)
			}
			if !added[kind] {
				kinds = append(kinds, schemaext.KindCoverage{Model: model, Knowledge: schemaext.GlobalKnowledge(schemaext.Knowledge{State: schemaext.Uninspected, Reason: "only projected declarations describe these settings"})})
				added[kind] = true
			}
			subjects = append(subjects, schemaext.SubjectCoverage{Kind: kind, Subject: slot.subject, Knowledge: schemaext.Knowledge{State: schemaext.Complete}})
		}
	}
	if len(kinds) == 0 {
		return source, nil
	}
	return schemaext.NewCoverage(schemaext.Desired, kinds, subjects)
}

// applyPredictedCollations sets the default collation, the inherited column
// collations, the stored column types and the column nullability the target's
// creation projection predicts, which a read of the created table reports. A column's Collate
// stays empty, as a read reports it for a column that takes the collation it
// inherits.
func applyPredictedCollations(db *catalog.Database, tables []schemaprojection.TableCreation) {
	for i, table := range tables {
		if table.Collation != "" {
			db.Tables[i].Collate = table.Collation
		}
		for j := range db.Tables[i].Columns {
			column := &db.Tables[i].Columns[j]
			if collation, found := table.ColumnCollations[column.Name]; found {
				column.EffectiveCollate = collation
			}
			if stored, found := table.ColumnTypes[column.Name]; found {
				column.DataType, column.ColumnType = stored, stored
			}
			if nullable, found := table.ColumnNullability[column.Name]; found {
				column.IsNullable = "NO"
				if nullable {
					column.IsNullable = "YES"
				}
			}
		}
	}
}

func applyPreparedColumnKeys(db *catalog.Database, tables []schemaprojection.TableCreation) {
	for i, table := range tables {
		if table.ColumnsPrepared {
			for j, predicted := range table.Columns {
				facets := db.Tables[i].Columns[j].Facets
				db.Tables[i].Columns[j] = predicted.Clone()
				db.Tables[i].Columns[j].Facets = facets
			}
		}
		if !table.ColumnPrimaryKeysPrepared {
			continue
		}
		keys := make(map[string]bool, len(table.ColumnPrimaryKeys))
		for _, name := range table.ColumnPrimaryKeys {
			keys[name] = true
		}
		for j := range db.Tables[i].Columns {
			db.Tables[i].Columns[j].IsPrimaryKey = keys[db.Tables[i].Columns[j].Name]
		}
	}
}
