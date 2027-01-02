package sqlschema

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/chengine"
)

// storageClauses are the clauses of a MergeTree table a copy takes over, each
// where its own statement does not write it: the keys of a table's settings for
// ClickHouse. The table TTL and the SETTINGS are not among them.
var storageClauses = []string{"partition_by", "primary_key", "order_by", "sample_by"}

// clauseWords are the words the clauses after an engine are written with.
var clauseWords = map[string]string{
	"partition_by": "PARTITION BY", "primary_key": "PRIMARY KEY", "order_by": "ORDER BY", "sample_by": "SAMPLE BY",
	"ttl": "TTL", "settings": "SETTINGS",
}

// appendTableCopy declares the table of `CREATE TABLE a AS b`, whose structure
// is the one the schema gives b where the statement stands: an ALTER TABLE
// before it is copied with the rest, and one after it changes b alone.
//
// The rules are ClickHouse's, measured alike on 24.10 and 26.12. A copy
// without an engine takes everything b has: the engine, its clauses and the
// comment. A copy that names its engine takes
//
//   - the columns, with their defaults, comments and codecs;
//   - the CHECK and ASSUME constraints;
//   - the comment, unless the statement writes one, be it an empty one;
//   - into an engine of the MergeTree family also the column TTLs, the skipping
//     indexes, the projections, and each of [storageClauses] the statement does
//     not write.
//
// A statement that writes a clause of the engine and no engine is refused. The
// two lines read one such statement as two different tables.
func appendTableCopy(database *schemamodel.Database, document *Document, node *ast.CreateTableNode, sourcePlatform string) error {
	source, found := findAlterTarget(database, document.base, node.StructureFrom, sourcePlatform)
	if !found {
		return undeclared(fmt.Errorf("%w: CREATE TABLE %s AS %s takes the columns of %s, which is no table this schema declares before it; "+
			"declare the table first, or write the columns of %s out",
			ErrUnmodeledStatement, node.Name, node.StructureFrom, node.StructureFrom, node.Name))
	}
	copied := ToTable(node, sourcePlatform)
	stated := copied.Overrides[sourcePlatform]
	if copied.Engine == "" {
		for _, key := range slices.Sorted(maps.Keys(clauseWords)) {
			if stated[key] != "" {
				return fmt.Errorf("%w: CREATE TABLE %s AS %s writes %s without ENGINE, which ClickHouse 24.10 and 26.12 read as different tables; "+
					"write the ENGINE as well", ptaherr.ErrUnsupportedFeature, node.Name, node.StructureFrom, clauseWords[key])
			}
		}
	}
	from := source.table.Clone()
	whole := copied.Engine == ""
	if whole {
		copied.Engine, copied.Facets = from.Engine, from.Facets
		maps.Copy(clickHouseSettings(&copied, sourcePlatform), from.Overrides[sourcePlatform])
	}
	copied.Comment = from.Comment
	if node.CommentStated {
		copied.Comment = node.Comment
	}
	settings := clickHouseSettings(&copied, sourcePlatform)
	delete(settings, "comment")
	if copied.Comment != "" {
		settings["comment"] = copied.Comment
	}
	sorted := whole || strings.HasSuffix(chengine.Name(copied.Engine), "MergeTree")
	ownKey := stated["primary_key"] != ""
	if sorted {
		for _, key := range storageClauses {
			if clause := from.Overrides[sourcePlatform][key]; settings[key] == "" && clause != "" {
				settings[key] = clause
			}
		}
		if !ownKey {
			copied.PrimaryKey, copied.PrimaryKeyParts = from.PrimaryKey, from.PrimaryKeyParts
		}
		copied.Projections = from.Projections
	}
	copied.Assumptions, copied.AssumptionsStated = from.Assumptions, from.AssumptionsStated

	declared := declaringDatabases(database, document.base)
	if err := refuseExistingEnum(declared, copied.QualifiedName(), sourcePlatform); err != nil {
		return err
	}
	document.declarations.extend(database)
	if document.base != nil || document.declarations.structs[copied.StructName] {
		copied.StructName = uniqueStructName(declared, copied)
	}
	// The indexes are found while the copy is not declared yet, so that none
	// of its own names reaches them.
	var indexes []schemamodel.Index
	if sorted {
		indexes = copiedIndexes(source, copied)
	}
	fields, err := copiedFields(source, copied, columnParts{key: sorted && !ownKey, sortedStorage: sorted})
	if err != nil {
		return err
	}
	constraints := copiedConstraints(source, copied)
	database.Tables = append(database.Tables, copied)
	database.Fields = append(database.Fields, fields...)
	database.Constraints = append(database.Constraints, constraints...)
	database.Indexes = append(database.Indexes, indexes...)
	return nil
}

// clickHouseSettings is the table's settings for the platform the document is
// written for, made where the table has none.
func clickHouseSettings(table *schemamodel.Table, sourcePlatform string) map[string]string {
	if table.Overrides == nil {
		table.Overrides = make(map[string]map[string]string)
	}
	if table.Overrides[sourcePlatform] == nil {
		table.Overrides[sourcePlatform] = make(map[string]string)
	}
	return table.Overrides[sourcePlatform]
}

// unsortedColumn is a column setting of an owner that keeps only a part of
// itself in a table whose engine is not one of the MergeTree family, such as a
// ClickHouse column's codec without its TTL. It answers nil where nothing is
// left.
type unsortedColumn interface {
	WithoutSortedStorage() schemaext.Value
}

// columnParts says which parts of a column its copy keeps: the PRIMARY KEY the
// column states itself, and the settings only a table of the MergeTree family
// has.
type columnParts struct {
	key, sortedStorage bool
}

// copiedFields are the columns of source as table declares them, with the parts
// kept names.
func copiedFields(source alterTarget, table schemamodel.Table, kept columnParts) ([]schemamodel.Field, error) {
	held, _ := tableColumns(source.databases, source.structName)
	fields := make([]schemamodel.Field, 0, len(held))
	for _, column := range held {
		field := column.Clone()
		field.StructName, field.RenamedFrom = table.StructName, ""
		if !kept.key {
			field.Primary = false
		}
		if !kept.sortedStorage {
			values, err := field.Facets.Values()
			if err != nil {
				return nil, err
			}
			for _, value := range values {
				setting, partial := value.(unsortedColumn)
				if !partial {
					continue
				}
				field.Facets = field.Facets.Without(value.Kind())
				if rest := setting.WithoutSortedStorage(); rest != nil {
					if field.Facets, err = field.Facets.With(rest); err != nil {
						return nil, err
					}
				}
			}
		}
		fields = append(fields, field)
	}
	return fields, nil
}

// copiedConstraints are the constraints of source as table declares them.
func copiedConstraints(source alterTarget, table schemamodel.Table) []schemamodel.Constraint {
	var constraints []schemamodel.Constraint
	for _, database := range source.databases {
		for _, held := range database.Constraints {
			if held.StructName != source.structName {
				continue
			}
			constraint := held.Clone()
			constraint.StructName, constraint.Table = table.StructName, table.QualifiedName()
			constraints = append(constraints, constraint)
		}
	}
	return constraints
}

// copiedIndexes are the indexes of source as table declares them.
func copiedIndexes(source alterTarget, table schemamodel.Table) []schemamodel.Index {
	var indexes []schemamodel.Index
	for _, database := range source.databases {
		for _, held := range database.Indexes {
			if !source.ownsIndex(held) {
				continue
			}
			index := held.Clone()
			if index.StructName != "" {
				index.StructName = table.StructName
			}
			index.TableName = table.QualifiedName()
			indexes = append(indexes, index)
		}
	}
	return indexes
}
