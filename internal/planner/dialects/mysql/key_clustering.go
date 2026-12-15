package mysql

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemacapture"
	"ptah.run/core/schemaext"
	"ptah.run/internal/constraintscope"
	"ptah.run/internal/mssqlkey"
	"ptah.run/internal/objectlookup"
	"ptah.run/internal/planner/keyrelease"
)

// clusteredKeysReleased drops an observed clustered rowstore key before a
// new clustered key takes its place. The regular constraint and index removal
// steps run after additions. On SQL Server, adding a second clustered key
// while the old one is present fails.
func (p *Planner) clusteredKeysReleased(diff *difftypes.SchemaDiff) (keyrelease.Releases, error) {
	var releases keyrelease.Releases
	if p.targetDialect() != platform.SQLServer {
		return releases, nil
	}
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	tables, err := clusteredKeyAdditions(diff, semantics)
	if err != nil || len(tables) == 0 {
		return releases, err
	}
	for _, observed := range diff.ObservedConstraintHosts {
		table := observed.Table.QualifiedName()
		added, found := tables[semantics.QualifiedTableIdentityKey(table)]
		if !found {
			continue
		}
		constraints, err := clusteredConstraintRemovals(diff, observed, added, semantics)
		if err != nil {
			return releases, err
		}
		indexes, err := clusteredIndexRemovals(diff, observed, added, semantics)
		if err != nil {
			return releases, err
		}
		releases.Constraints = append(releases.Constraints, constraints...)
		releases.Indexes = append(releases.Indexes, indexes...)
	}
	return releases, nil
}

func clusteredKeyAdditions(diff *difftypes.SchemaDiff, semantics identifier.Semantics) (map[string]string, error) {
	tables := make(map[string]string)
	record := func(table, name string) error {
		key := semantics.QualifiedTableIdentityKey(table)
		if prior, found := tables[key]; found {
			return clusteringConflict(table, name, prior)
		}
		tables[key] = name
		return nil
	}
	for _, add := range diff.ConstraintsAdded {
		if add.RenamedFrom == "" && clusteredConstraint(add.Type, add.Facets) {
			if err := record(add.TableName, add.Name); err != nil {
				return nil, err
			}
		}
	}
	for _, add := range diff.IndexesAdded {
		if strings.EqualFold(add.Index.Type, mssqlkey.Clustered) {
			if err := record(add.TableName, add.Index.Name); err != nil {
				return nil, err
			}
		}
	}
	return tables, nil
}

func clusteredConstraintRemovals(
	diff *difftypes.SchemaDiff, observed schemacapture.TableObservation, added string, semantics identifier.Semantics,
) ([]difftypes.ConstraintRemovalInfo, error) {
	table := observed.Table.QualifiedName()
	var removals []difftypes.ConstraintRemovalInfo
	for _, constraint := range observed.Constraints {
		if !clusteredConstraint(constraint.Type, constraint.Facets) {
			continue
		}
		identity := constraintscope.Identity(semantics, table, constraint.Name)
		renamed := slices.ContainsFunc(diff.ConstraintsAdded, func(add difftypes.ConstraintAdditionInfo) bool {
			return add.RenamedFrom != "" && constraintscope.Identity(semantics, add.TableName, add.RenamedFrom) == identity
		})
		at := slices.IndexFunc(diff.ConstraintsRemoved, func(removal difftypes.ConstraintRemovalInfo) bool {
			return removal.Identity == identity
		})
		if renamed || at < 0 {
			return nil, clusteringConflict(table, added, constraint.Name)
		}
		removals = append(removals, diff.ConstraintsRemoved[at])
	}
	return removals, nil
}

func clusteredIndexRemovals(
	diff *difftypes.SchemaDiff, observed schemacapture.TableObservation, added string, semantics identifier.Semantics,
) ([]difftypes.IndexRef, error) {
	table := observed.Table.QualifiedName()
	indexRemovals := diff.IndexRemovals()
	var removals []difftypes.IndexRef
	for _, index := range observed.Indexes {
		if !strings.EqualFold(index.Method, mssqlkey.Clustered) {
			continue
		}
		at := slices.IndexFunc(indexRemovals, func(removal difftypes.IndexRef) bool {
			return objectlookup.Same(removal.TableName, table, semantics) &&
				semantics.IndexIdentityKey(removal.Name) == semantics.IndexIdentityKey(index.Name)
		})
		if at < 0 {
			return nil, clusteringConflict(table, added, index.Name)
		}
		removals = append(removals, indexRemovals[at])
	}
	return removals, nil
}

func clusteringConflict(table, added, other string) error {
	return fmt.Errorf("%w: SQL Server table %q would have both %q and %q clustered; select one clustered key",
		ptaherr.ErrInvalidSchemaDiff, table, added, other)
}

// clusteredConstraint reports whether key is a rowstore constraint that
// orders its table.
func clusteredConstraint(kind string, facets schemaext.Facets) bool {
	if !isKeyType(kind) {
		return false
	}
	layout, _ := mssqlkey.Layout(facets)
	return layout == mssqlkey.Clustered
}

// primaryKeyFacetsForAddition gives a new primary key the remaining layout
// when a clustered UNIQUE on the same table is added later in the plan.
// A declared or inherited layout already states what to write.
func (p *Planner) primaryKeyFacetsForAddition(add difftypes.ConstraintAdditionInfo, diff *difftypes.SchemaDiff) schemaext.Facets {
	if p.targetDialect() != platform.SQLServer || !add.Facets.IsZero() {
		return add.Facets
	}
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	for _, other := range diff.ConstraintsAdded {
		if other.Type == "UNIQUE" && clusteredConstraint(other.Type, other.Facets) &&
			objectlookup.Same(other.TableName, add.TableName, semantics) {
			return mssqlkey.Facets(mssqlkey.Nonclustered)
		}
	}
	return add.Facets
}

// addedClusteredIndexTables names tables whose separately created clustered
// index needs the clustered slot left free by CREATE TABLE.
func (p *Planner) addedClusteredIndexTables(diff *difftypes.SchemaDiff, semantics identifier.Semantics) map[string]bool {
	if p.targetDialect() != platform.SQLServer || len(diff.TablesAdded) == 0 {
		return nil
	}
	tables := make(map[string]bool)
	for _, add := range diff.IndexesAdded {
		if strings.EqualFold(add.Index.Type, mssqlkey.Clustered) {
			tables[semantics.QualifiedTableIdentityKey(add.TableName)] = true
		}
	}
	return tables
}
