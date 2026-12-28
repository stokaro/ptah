package mysql

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/internal/mysqlindex"
	"ptah.run/internal/readscope"
)

// readIndexBlockSizes supplements STATISTICS with the hint only SHOW CREATE
// TABLE reports. It describes the hint of every index and primary key, which
// the schema's coverage claims, and gives an index the MySQL owner's
// observation where it says more than its absence: a hint, or a MySQL table
// that keeps one (see [mysqlschema.ObservationNeeded]). The primary index's
// observation is returned by table name for the key's constraint, where one is
// needed. QueryRow completes before the next query, so a reader using one
// transaction does not hold an open result while asking for another.
//
// SHOW CREATE TABLE names one table, so it is sent only for a table the run
// keeps ([readscope.Keeps]); current is the database the selectors read an
// unqualified name in, as in [Reader.storedBodyRead]. A table an --include or
// --exclude selector leaves out is seen only through the catalog queries that
// list the whole database, and a failure to read its definition cannot fail
// the run.
func (r *Reader) readIndexBlockSizes(ctx context.Context, dialect, dbName, current string, schema *catalog.Database) (map[string]schemaext.Facets, error) {
	claim, err := mysqlschema.IndexBlockSizeCoverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, nil)
	if err != nil {
		return nil, err
	}
	if schema.FeatureCoverage, err = schema.FeatureCoverage.Combine(claim); err != nil {
		return nil, err
	}
	if len(schema.Indexes) == 0 {
		return make(map[string]schemaext.Facets), nil
	}
	scope := readscope.Read{Dialect: dialect, Current: current}
	fulltext := make(map[string]bool)
	for _, index := range schema.Indexes {
		if strings.EqualFold(index.Method, "FULLTEXT") {
			fulltext[index.TableName] = true
		}
	}
	var keeping []catalog.Table
	for _, table := range schema.Tables {
		if fulltext[table.Name] || mysqlindex.KeepsBlockSize(dialect, table.RowFormat) {
			keeping = append(keeping, table)
			scope.Objects = append(scope.Objects, readscope.Object{Kind: readscope.Tables, Schema: cmp.Or(table.Schema, dbName), Name: table.Name})
		}
	}
	kept := readscope.Keeps(ctx, scope)
	retained := make(map[string]bool, len(keeping))
	known := make(map[indexKey]bool, len(schema.Indexes))
	for _, index := range schema.Indexes {
		known[indexKey{table: index.TableName, index: index.Name}] = true
	}
	sizes := make(map[indexKey]uint64)
	parsers := make(map[indexKey]string)
	for position, table := range keeping {
		if !kept[position] {
			continue
		}
		retained[table.Name] = mysqlindex.KeepsBlockSize(dialect, table.RowFormat)
		var name, ddl string
		query := "SHOW CREATE TABLE `" + strings.ReplaceAll(dbName, "`", "``") + "`.`" + strings.ReplaceAll(table.Name, "`", "``") + "`"
		if err := r.db.QueryRowContext(ctx, query).Scan(&name, &ddl); err != nil {
			return nil, fmt.Errorf("table %q: %w", table.Name, err)
		}
		plugins := make(map[string]string)
		read, err := mysqlindex.ReadIndexOptions(ddl, plugins)
		for index, parser := range plugins {
			parsers[indexKey{table: table.Name, index: index}] = parser
		}
		if err != nil {
			return nil, fmt.Errorf("table %q: %w", table.Name, err)
		}
		for _, index := range slices.Sorted(maps.Keys(read)) {
			key := indexKey{table: table.Name, index: index}
			if !known[key] {
				return nil, fmt.Errorf("table %q: SHOW CREATE TABLE reports KEY_BLOCK_SIZE for index %q absent from STATISTICS", table.Name, index)
			}
			sizes[key] = read[index]
		}
	}
	return recordIndexOptions(dialect, schema, retained, sizes, parsers)
}

// recordIndexOptions attaches the options to their indexes. A primary
// key's constraint carries its block size, so return those separately.
func recordIndexOptions(dialect string, schema *catalog.Database, retained map[string]bool,
	sizes map[indexKey]uint64, parsers map[indexKey]string,
) (map[string]schemaext.Facets, error) {
	primary := make(map[string]schemaext.Facets)
	for i := range schema.Indexes {
		index := &schema.Indexes[i]
		if parser := parsers[indexKey{table: index.TableName, index: index.Name}]; parser != "" {
			facets, err := mysqlschema.WithObservedParser(index.Facets, parser)
			if err != nil {
				return nil, fmt.Errorf("read FULLTEXT index %q: %w", index.Name, err)
			}
			index.Facets = facets
		}
		observed := mysqlschema.ObservedIndexBlockSize{
			KeyBlockSize: sizes[indexKey{table: index.TableName, index: index.Name}], Retained: retained[index.TableName],
		}
		if !mysqlschema.ObservationNeeded(dialect, observed) {
			continue
		}
		facets, err := mysqlschema.WithObservedIndexBlockSize(schemaext.Facets{}, observed)
		if err != nil {
			return nil, fmt.Errorf("index %q on table %q: %w", index.Name, index.TableName, err)
		}
		if index.IsPrimary {
			primary[index.TableName] = facets
			continue
		}
		if index.Facets, err = index.Facets.Merge(facets); err != nil {
			return nil, fmt.Errorf("index %q on table %q: %w", index.Name, index.TableName, err)
		}
	}
	return primary, nil
}

// carryPrimaryKeyOptions keeps the primary index's parts, comment and
// block-size hint on the constraint that owns it. Primary indexes are
// excluded from ordinary index comparison.
func carryPrimaryKeyOptions(schema *catalog.Database, blockSizes map[string]schemaext.Facets) error {
	primary := make(map[string]int)
	for i, constraint := range schema.Constraints {
		if constraint.Type == "PRIMARY KEY" {
			primary[constraint.TableName] = i
		}
	}
	for _, index := range schema.Indexes {
		if !index.IsPrimary {
			continue
		}
		rich := slices.ContainsFunc(index.Parts, func(part catalog.IndexPart) bool { return part.Prefix != "" || part.Desc })
		i, found := primary[index.TableName]
		if !found {
			// A read-only MariaDB session can see STATISTICS without the
			// PRIMARY row in TABLE_CONSTRAINTS. Its index still describes the key.
			if !rich {
				continue
			}
			i = len(schema.Constraints)
			schema.Constraints = append(schema.Constraints, catalog.Constraint{
				Name: index.Name, Type: "PRIMARY KEY", TableName: index.TableName, Schema: index.Schema,
				ColumnNames: slices.Clone(index.Columns),
			})
		}
		constraint := &schema.Constraints[i]
		facets, err := constraint.Facets.Merge(blockSizes[constraint.TableName])
		if err != nil {
			return fmt.Errorf("primary key of table %q: %w", constraint.TableName, err)
		}
		constraint.Comment, constraint.Facets = index.Comment, facets
		if rich {
			constraint.PrimaryKeyParts = slices.Clone(index.Parts)
		}
	}
	return nil
}
