package mssql

import (
	"context"
	"database/sql"
	"strconv"

	"ptah.run/catalog"
)

// readSequences reads the standalone sequences the connected database declares.
//
// The whole difficulty is that sys.sequences reports every option filled in,
// including the ones the author never wrote. `CREATE SEQUENCE s` with no
// clauses at all comes back with start_value and minimum_value both
// -9223372036854775808 and maximum_value 9223372036854775807 -- the bigint
// bounds -- because the engine resolved the defaults at creation time and there
// is no column recording which of them the statement actually named. Measured
// on SQL Server 2025 (RTM-CU8), 17.0.4075.5.
//
// That is safe here for one reason, and it is worth stating because it is the
// property that keeps an apply loop from re-planning the same sequence forever:
// the comparator only compares options the DECLARATION sets, and treats a nil
// one as unmanaged. So a fully populated read against a declaration that named
// nothing produces no change. A declaration that names an option is asking to
// manage it, and then the concrete catalog value is exactly what it has to be
// compared against.
//
// is_cached and cache_size are two facts, not one. is_cached = 1 with a NULL
// cache_size is the server choosing the size, which no declaration can ask for
// by number, so it reads as unset. is_cached = 0 is NO CACHE, which
// schemamodel.Sequence has no way to spell either; it also reads as unset, and the
// renderer's own NO CACHE stays reachable through a declared cache of zero.
//
// The numbers are read as text: a sequence of a decimal type counts past the
// 64-bit range the model holds, and one that does is returned as an object Ptah
// does not model, so the rest of the database reads.
func (r *Reader) readSequences(ctx context.Context) ([]catalog.Sequence, []catalog.UnmodeledObject, error) {
	query := `
		SELECT s.name, sq.name,
			   CASE WHEN t.name IN ('decimal', 'numeric') AND t.is_user_defined = 0
					THEN CONCAT(t.name, '(', sq.precision, ',0)') ELSE t.name END,
			   CAST(sq.start_value AS varchar(41)), CAST(sq.increment AS varchar(41)),
			   CAST(sq.minimum_value AS varchar(41)), CAST(sq.maximum_value AS varchar(41)),
			   CAST(sq.current_value AS varchar(41)),
			   sq.is_cycling, sq.is_cached, sq.cache_size
		FROM sys.sequences AS sq
		JOIN sys.schemas AS s ON s.schema_id = sq.schema_id
		JOIN sys.types AS t ON t.user_type_id = sq.user_type_id
		WHERE sq.is_ms_shipped = 0
			  AND (` + schemaPredicatePlaceholder + `)
		ORDER BY s.name, sq.name`
	rows, err := r.db.QueryContext(ctx, r.queryWithSchemaPredicate(query), r.schemaArgs()...)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()

	var sequences []catalog.Sequence
	var unread []catalog.UnmodeledObject
	for rows.Next() {
		var row sequenceRow
		if err := rows.Scan(&row.schema, &row.name, &row.typeName,
			&row.start, &row.increment, &row.minValue, &row.maxValue, &row.current,
			&row.cycling, &row.cache.cached, &row.cache.size); err != nil {
			return nil, nil, err
		}
		sequence, ok := row.sequence()
		sequence.Schema = r.outputSchema(sequence.Schema)
		if !ok {
			unread = append(unread, catalog.UnmodeledObject{
				Kind: "sequence", Schema: sequence.Schema, Name: sequence.Name, Reason: wideSequenceReason,
			})
			continue
		}
		sequences = append(sequences, sequence)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	return sequences, unread, nil
}

// wideSequenceReason is why a sequence is read by name alone.
const wideSequenceReason = "it counts past the 64-bit range, which is all Ptah holds of a sequence"

// sequenceRow is one sys.sequences row as [Reader.readSequences] reads it.
type sequenceRow struct {
	schema, name, typeName                        string
	start, increment, minValue, maxValue, current string
	cycling                                       bool
	cache                                         sequenceCacheFacts
}

// sequence is the row in the shared shape, and false where the row states a
// number the shape has no room for.
func (row sequenceRow) sequence() (catalog.Sequence, bool) {
	sequence := catalog.Sequence{
		Schema: row.schema, Name: row.name, DataType: row.typeName,
		Cycle: row.cycling, Cache: row.cache.managedOption(),
	}
	for _, number := range []struct {
		text  string
		field **int64
	}{
		{row.start, &sequence.Start},
		{row.increment, &sequence.Increment},
		{row.minValue, &sequence.MinValue},
		{row.maxValue, &sequence.MaxValue},
	} {
		value, err := strconv.ParseInt(number.text, 10, 64)
		if err != nil {
			return sequence, false
		}
		*number.field = &value
	}
	// The counter is between two bounds the shape holds.
	last, err := strconv.ParseInt(row.current, 10, 64)
	if err != nil {
		return sequence, false
	}
	sequence.LastValue = &last
	return sequence, true
}

// sequenceCacheFacts is what sys.sequences reports about a sequence's cache,
// which is two facts rather than one.
type sequenceCacheFacts struct {
	cached bool
	size   sql.NullInt64
}

// managedOption decides which of the two facts becomes a managed option.
//
// A cached sequence with a size is the only combination a declaration can
// express, so it is the only one that reads as set. A cached sequence with a
// NULL size is the server choosing, and an uncached one is NO CACHE; neither
// has a spelling in schemamodel.Sequence, and reporting a number for either would
// make every such sequence compare unequal against a declaration that named
// one.
func (f sequenceCacheFacts) managedOption() *int64 {
	if !f.cached || !f.size.Valid {
		return nil
	}
	size := f.size.Int64
	return &size
}
