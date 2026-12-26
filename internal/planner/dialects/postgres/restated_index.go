package postgres

import (
	"fmt"
	"regexp"
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/schemacapture"
	"ptah.run/internal/tableref"
)

// restatedIndex is an index a rebuild drops and creates again as the catalog
// holds it.
//
// An index of a partitioned table has a copy on each partition, which leaves
// with it. pg_get_indexdef writes such an index with ON ONLY, and created that
// way it has no copy and is not valid: measured on PostgreSQL 18, a unique one
// then takes duplicate rows without an error. Without ONLY the server gives
// each partition a copy under a name of its own choice, and takes an index the
// partition already has where one fits. So the copies come back first, each
// under the name and with the comment it had, the ones of the deepest
// partitions before the others, and the index of the table takes them over.
type restatedIndex struct {
	table string
	index catalog.Index
	// definition is the statement that creates the index.
	definition string
	// copies are the indexes of the partitions, in the order they come back.
	copies []restatedIndex
}

// restateIndex is index of the observed table as a rebuild creates it again,
// where table is the name the plan gives the table. It is false for a definition
// of a shape Ptah does not know.
func restateIndex(observed schemacapture.TableObservation, index catalog.Index, table string) (restatedIndex, bool) {
	definition, ok := restatedIndexDefinition(index.Definition, table)
	if !ok {
		return restatedIndex{}, false
	}
	restated := restatedIndex{table: table, index: index, definition: definition}
	for _, held := range observed.PartitionIndexes {
		if !held.PartitionAttached || !sameIndexShape(held, index) {
			continue
		}
		partition := partitionName(observed, held.Schema, held.TableName, table)
		// A copy whose text is of another shape comes back under the name the
		// server gives it.
		if definition, ok := restatedIndexDefinition(held.Definition, partition); ok {
			restated.copies = append(restated.copies, restatedIndex{table: partition, index: held, definition: definition})
		}
	}
	return restated, true
}

// statements are what brings the index back: its copies, the index and the
// comments of each.
func (r restatedIndex) statements() []string {
	var statements []string
	for _, held := range r.copies {
		statements = append(statements, held.statements()...)
	}
	statements = append(statements, r.definition)
	if r.index.Comment != "" {
		statements = append(statements, fmt.Sprintf("COMMENT ON INDEX %s IS %s", quotePostgresIdentifierPath(r.name()), quotePostgresLiteral(r.index.Comment)))
	}
	return statements
}

// name is the index in the schema of its table.
func (r restatedIndex) name() string { return qualifiedIndexName(r.table, r.index) }

// sameIndexShape reports whether the server attaches a to b: it asks for the
// same access method, keys, predicate and uniqueness.
func sameIndexShape(a, b catalog.Index) bool {
	return a.IsUnique == b.IsUnique && a.Method == b.Method && a.Condition == b.Condition &&
		slices.Equal(a.Columns, b.Columns) && slices.Equal(a.Parts, b.Parts) && slices.Equal(a.IncludeColumns, b.IncludeColumns)
}

// partitionName is a partition of the observed table as the plan names it: in
// the schema the plan gives the table where the partition shares it, which is
// none for a target bound to one schema.
func partitionName(observed schemacapture.TableObservation, schema, name, table string) string {
	if ref, ok := tableref.Parse(table); ok && schema == observed.Table.Schema {
		schema = ref.Schema
	}
	return tableref.Canonical(schema, name)
}

// indexDefinitionTable splits the text pg_get_indexdef returns around the
// table it names: CREATE [UNIQUE] INDEX name ON [ONLY] table USING ...
var indexDefinitionTable = regexp.MustCompile(
	`(?s)^(CREATE (?:UNIQUE )?INDEX (?:"(?:[^"]|"")*"|[^\s"]+) ON )(?:ONLY )?` +
		`((?:(?:"(?:[^"]|"")*"|[^\s".]+)\.)?(?:"(?:[^"]|"")*"|[^\s".]+))` +
		`( USING .*)$`,
)

// restatedIndexDefinition is definition, the index as pg_get_indexdef writes
// it, naming its table the way the rest of the plan does and with the copies of
// a partitioned table among what it creates; see [restatedIndex]. The server
// names the table with the schema it was read in; a plan written for a
// schema-bound target names it without one, and replaying the definition as
// read would create the index in the schema of the database the plan was made
// from. A definition of another shape is not restated, and the guard refuses
// the rebuild naming the index instead.
func restatedIndexDefinition(definition, table string) (string, bool) {
	parts := indexDefinitionTable.FindStringSubmatch(definition)
	if parts == nil {
		return "", false
	}
	return parts[1] + quotePostgresIdentifierPath(table) + parts[3], true
}
