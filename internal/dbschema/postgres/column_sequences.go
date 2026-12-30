package postgres

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/internal/tableref"
)

// columnSequencesQuery reads the links pg_depend records between the columns
// of one schema and sequences. A default (a pg_attrdef row) is linked to every
// relation its expression names with deptype 'n', so a link names the
// sequence a default draws from by OID, whatever the default's text prints;
// measured on PostgreSQL 18.7 and YugabyteDB 2026.1.2, while CockroachDB
// v26.4.1 records no such link. A sequence is linked to the column that owns
// it with deptype 'a' (OWNED BY, or a serial column's) or 'i' (an identity
// column's), on all three.
//
// The type of an owned sequence is the last column, read by the expression
// that replaces %s; see [Reader.ownedSequenceTypeExpr].
const columnSequencesQuery = `
		SELECT 'draws', c.relname, a.attname, sn.nspname, s.relname, ''
		FROM pg_attrdef ad
		JOIN pg_class c ON c.oid = ad.adrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		JOIN pg_attribute a ON a.attrelid = ad.adrelid AND a.attnum = ad.adnum AND NOT a.attisdropped
		JOIN pg_depend d ON d.classid = 'pg_attrdef'::regclass
			AND d.objid = ad.oid
			AND d.refclassid = 'pg_class'::regclass
			AND d.deptype = 'n'
		JOIN pg_class s ON s.oid = d.refobjid AND s.relkind = 'S'
		JOIN pg_namespace sn ON sn.oid = s.relnamespace
		WHERE n.nspname = $1
		UNION ALL
		SELECT 'owns', c.relname, a.attname, sn.nspname, s.relname, %s
		FROM pg_depend d
		JOIN pg_class s ON s.oid = d.objid AND s.relkind = 'S'
		JOIN pg_namespace sn ON sn.oid = s.relnamespace
		JOIN pg_class c ON c.oid = d.refobjid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = d.refobjsubid AND NOT a.attisdropped
		WHERE d.classid = 'pg_class'::regclass
			AND d.refclassid = 'pg_class'::regclass
			AND d.deptype IN ('a', 'i')
			AND n.nspname = $1`

// ownedSequenceTypeExpr reads the integer type of the sequence s, on a target
// whose serial column can hold a sequence of another type than its own
// ([descriptor.Comparison.SerialSequenceType]), and is empty elsewhere.
func (r *Reader) ownedSequenceTypeExpr() string {
	if described, _ := platform.Lookup(r.dialect); !described.Comparison.SerialSequenceType {
		return "''"
	}
	return "COALESCE((SELECT format_type(q.seqtypid, NULL) FROM pg_sequence q WHERE q.seqrelid = s.oid), '')"
}

// columnKey names a column of a table in the schema a read describes.
type columnKey struct {
	table, column string
}

// sequenceRef is a sequence as the catalog names it: the schema it is in and
// its name.
type sequenceRef struct {
	schema, name string
}

// columnSequenceLinks are the links [columnSequencesQuery] reads, by column:
// the sequences its default draws from, and the ones it owns. types is the
// integer type of each owned sequence, empty where the target's is not read.
type columnSequenceLinks struct {
	draws, owns map[columnKey][]sequenceRef
	types       map[sequenceRef]string
}

// readColumnSequences settles which sequence each column of columnsByTable,
// the columns of schemaName keyed by table, owns and draws from, where the
// catalog records the links ([capability.CatalogDependencies]).
//
// A column keeps [catalog.Column.OwnedSequence] only where the catalog links
// the sequence to it as its owner. pg_get_serial_sequence, which the column
// read reports, names on CockroachDB every sequence a column draws from as
// well, measured on v26.4.1. Without the check a column drawing from another
// table's identity sequence reads as owning it, and is written back as a
// serial column of its own.
//
// [catalog.Column.DefaultSequenceSchema] and [catalog.Column.DefaultSequence]
// name the one sequence a column's default draws from: the one pg_depend links
// the default to, or where the catalog links none, as CockroachDB's does not,
// the one pg_get_serial_sequence reported, which there names it by the
// reference the server stores rather than by the default's text. A column
// that owns the sequence is filled in too, and [keepColumnSequencesOnly]
// clears it once the read of the sequences has said which columns own theirs.
//
// The default's text cannot say which sequence it draws from. PostgreSQL
// prints a sequence on the reading session's search_path unqualified: a
// default of a table in schema app reads nextval('pub_seq'::regclass) for
// public.pub_seq, so the text read as a name in the table's schema names
// app.pub_seq, a sequence that need not exist.
func (r *Reader) readColumnSequences(
	ctx context.Context,
	schemaName string,
	columnsByTable map[string][]catalog.Column,
	reported map[columnKey]string,
) error {
	if !r.caps.Has(capability.Sequences) || len(reported) == 0 && !drawsFromSequence(columnsByTable) {
		return nil
	}
	links := columnSequenceLinks{draws: make(map[columnKey][]sequenceRef), owns: make(map[columnKey][]sequenceRef)}
	linked := r.caps.Has(capability.CatalogDependencies)
	if linked {
		var err error
		if links, err = r.queryColumnSequences(ctx, schemaName); err != nil {
			return err
		}
	}
	for table, columns := range columnsByTable {
		sourceSchema := schemaName
		if sourceSchema == "" {
			ref, _ := tableref.Parse(table)
			sourceSchema = ref.Schema
		}
		for i := range columns {
			column := &columns[i]
			key := columnKey{table: table, column: column.Name}
			if linked && column.OwnedSequence != "" &&
				!slices.Contains(links.owns[key], sequenceRef{schema: sourceSchema, name: column.OwnedSequence}) {
				column.OwnedSequence = ""
				column.IsAutoIncrement = false
			}
			column.OwnedSequenceType = differingSequenceType(*column, links.types[sequenceRef{schema: sourceSchema, name: column.OwnedSequence}])
			if column.ColumnDefault == nil {
				continue
			}
			sequence, ok := defaultSequence(links.draws[key], reported[key])
			if !ok {
				continue
			}
			column.DefaultSequenceSchema = r.referencedSchema(sequence.schema)
			column.DefaultSequence = sequence.name
		}
	}
	return nil
}

// queryColumnSequences runs [columnSequencesQuery] for schemaName.
func (r *Reader) queryColumnSequences(ctx context.Context, schemaName string) (columnSequenceLinks, error) {
	links := columnSequenceLinks{
		draws: make(map[columnKey][]sequenceRef), owns: make(map[columnKey][]sequenceRef), types: make(map[sequenceRef]string),
	}
	rows, err := r.catalogQuery(ctx, fmt.Sprintf(columnSequencesQuery, r.ownedSequenceTypeExpr()), schemaName)
	if err != nil {
		return links, fmt.Errorf("failed to query the sequences columns own and draw from: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var kind, sequenceType string
		var key columnKey
		var sequence sequenceRef
		if err := rows.Scan(&kind, &key.table, &key.column, &sequence.schema, &sequence.name, &sequenceType); err != nil {
			return links, fmt.Errorf("failed to scan a sequence a column owns or draws from: %w", err)
		}
		key.table = catalogTableKey(schemaName, rows.schema, key.table)
		byColumn := links.draws
		if kind == "owns" {
			byColumn = links.owns
			links.types[sequence] = sequenceType
		}
		byColumn[key] = append(byColumn[key], sequence)
	}
	if err := rows.Err(); err != nil {
		return links, fmt.Errorf("failed to iterate the sequences columns own and draw from: %w", err)
	}
	return links, nil
}

// differingSequenceType is sequenceType, the type of the sequence column owns,
// where a serial column's differs from the column's own, and empty otherwise;
// see [catalog.Column.OwnedSequenceType].
func differingSequenceType(column catalog.Column, sequenceType string) string {
	if column.IdentityGeneration != "" || strings.EqualFold(sequenceType, column.DataType) {
		return ""
	}
	return sequenceType
}

// defaultSequence is the one sequence a default draws from: the one linked
// names where the catalog links the default to sequences, and otherwise the
// one pg_get_serial_sequence reported, a qualified name the server quoted as
// quote_ident does. A default linked to two sequences draws from neither
// alone, and answers false with the zero value.
func defaultSequence(linked []sequenceRef, reported string) (sequenceRef, bool) {
	switch len(linked) {
	case 0:
	case 1:
		return linked[0], true
	default:
		return sequenceRef{}, false
	}
	ref, ok := tableref.Parse(reported)
	if !ok || !ref.Qualified {
		return sequenceRef{}, false
	}
	return sequenceRef{schema: ref.Schema, name: ref.Name}, true
}

// drawsFromSequence reports whether a column of columnsByTable has a default
// that calls nextval, the one function that draws from a sequence.
func drawsFromSequence(columnsByTable map[string][]catalog.Column) bool {
	for _, columns := range columnsByTable {
		for _, column := range columns {
			if column.ColumnDefault != nil && strings.Contains(strings.ToLower(*column.ColumnDefault), "nextval(") {
				return true
			}
		}
	}
	return false
}
