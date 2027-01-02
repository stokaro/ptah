package mysqlrender

import (
	"fmt"
	"maps"
	"slices"

	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/dialect/mysql/mysqlsecondary"
	"ptah.run/internal/mysqlpartition"
)

// ValidateTableFacets checks the table values the MySQL-family renderer
// consumes: a table's declared options, its partitioning and its secondary
// engine, whose server support [SecondaryEngineOption] checks. An empty
// collection is valid. Any other active kind wraps
// ptaherr.ErrUnsupportedFeature, and an invalid declaration wraps
// schemaext.ErrInvalidValue.
func ValidateTableFacets(facets schemaext.Facets) error {
	if _, err := TableOptions(facets); err != nil {
		return err
	}
	if _, err := PartitionClause(facets); err != nil {
		return err
	}
	_, _, err := mysqlsecondary.Engine(facets)
	return err
}

// PartitionClause returns the `PARTITION BY ...` clause of the partitioning a
// table declares, or "" for a table that declares none. Any active kind that
// is not one of the owner's table models is refused, and so is an invalid
// declaration.
func PartitionClause(facets schemaext.Facets) (string, error) {
	if err := ownedTableKinds(facets); err != nil {
		return "", err
	}
	value, _, err := schemaext.FacetAs[*mysqlschema.DesiredPartition](facets, mysqlschema.PartitionKind)
	if err != nil || value == nil {
		return "", err
	}
	if err := mysqlschema.ValidateDesiredPartition(value); err != nil {
		return "", err
	}
	return "PARTITION BY " + mysqlpartition.Clause(mysqlschema.Partitioning(*value)), nil
}

// tableKinds are the table models the MySQL family's renderer writes.
func tableKinds() []schemaext.Kind {
	return []schemaext.Kind{mysqlschema.TableKind, mysqlschema.PartitionKind, mysqlsecondary.EngineKind}
}

func ownedTableKinds(facets schemaext.Facets) error {
	for _, kind := range facets.Kinds() {
		if !slices.Contains(tableKinds(), kind) {
			return fmt.Errorf("%w: MySQL table facet %q is not supported", ptaherr.ErrUnsupportedFeature, kind)
		}
	}
	return nil
}

// TableOptions returns the options a table declares, or nil for a table that
// declares none. Any active kind that is not one of the owner's table models
// is refused.
func TableOptions(facets schemaext.Facets) (*mysqlschema.DesiredTable, error) {
	if err := ownedTableKinds(facets); err != nil {
		return nil, err
	}
	value, _, err := schemaext.FacetAs[*mysqlschema.DesiredTable](facets, mysqlschema.TableKind)
	if err != nil || value == nil {
		return nil, err
	}
	if err := mysqlschema.ValidateDesiredTable(value); err != nil {
		return nil, err
	}
	return value, nil
}

// CreateTableOptions writes the declared options as the CREATE TABLE options
// they are, ENGINE, AUTO_INCREMENT and CHARSET, over options that already hold
// them: a declared option is the one written. options is not changed, and a
// table without the facet returns a copy of it.
//
// An option named PARTITION_BY, which a SQL document that names no target
// carries for a PARTITION BY clause, is refused with an error wrapping
// [ptaherr.ErrUnsupportedFeature]: such a document reads the clause as an
// option rather than as the partitioning, and written as an option the clause
// is one no server parses.
func CreateTableOptions(facets schemaext.Facets, options map[string]string) (map[string]string, error) {
	if _, declared := options[mysqlpartition.Option]; declared {
		return nil, fmt.Errorf("%w: PARTITION BY was read as a table option by a SQL document that names no target; "+
			"name mysql or mariadb as the document's target so the partitioning is read", ptaherr.ErrUnsupportedFeature)
	}
	result := make(map[string]string, len(options)+3)
	maps.Copy(result, options)
	declared, err := TableOptions(facets)
	if err != nil || declared == nil {
		return result, err
	}
	for _, option := range []struct{ key, value string }{
		{"ENGINE", declared.Engine}, {"AUTO_INCREMENT", declared.AutoIncrement}, {"CHARSET", declared.Charset},
	} {
		if option.value != "" {
			result[option.key] = option.value
		}
	}
	return result, nil
}
