package postgres

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
)

// identityOptionsQuery reads the sequence behind each identity column of one
// schema. pg_depend links an identity column to its sequence with deptype
// 'i', on PostgreSQL 18.7, YugabyteDB 2026.1.2 and CockroachDB v26.4.1 alike.
// The column's type is read too, because the bounds a sequence takes by
// default are the bounds of that type. The cache is pg_sequences.cache_size:
// pg_sequence.seqcache reads 1 for every sequence on CockroachDB v26.4.1,
// and is the same value on PostgreSQL and YugabyteDB.
const identityOptionsQuery = `
		SELECT c.relname, a.attname, format_type(a.atttypid, NULL), sn.nspname, sc.relname,
			s.seqstart, s.seqincrement, s.seqmin, s.seqmax, COALESCE(ps.cache_size, s.seqcache), s.seqcycle
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		JOIN pg_attribute a ON a.attrelid = c.oid
			AND a.attidentity IN ('a', 'd')
			AND NOT a.attisdropped
		JOIN pg_depend d ON d.refclassid = 'pg_class'::regclass
			AND d.refobjid = c.oid
			AND d.refobjsubid = a.attnum
			AND d.classid = 'pg_class'::regclass
			AND d.deptype = 'i'
		JOIN pg_sequence s ON s.seqrelid = d.objid
		JOIN pg_class sc ON sc.oid = s.seqrelid
		JOIN pg_namespace sn ON sn.oid = sc.relnamespace
		LEFT JOIN pg_sequences ps ON ps.schemaname = sn.nspname AND ps.sequencename = sc.relname
		WHERE n.nspname = $1`

// yugabyteSequenceCacheFloor is the fewest values a YugabyteDB sequence
// caches. YugabyteDB 2026.1.2 raises a smaller cache to it
// (ysql_sequence_cache_minval) and reports the raised value: a sequence
// declared with CACHE 20, and one declared with none, both read 100.
const yugabyteSequenceCacheFloor = 100

// readIdentityOptions fills in the options of the sequence behind each
// identity column of columnsByTable, the columns of schemaName keyed by
// table: [catalog.Column.IdentityStart] and [catalog.Column.IdentityIncrement]
// where each is not 1, and [catalog.Column.IdentityOptions] where the
// sequence differs from a default one in more than those two.
//
// Without them, a description of the table renders a bare GENERATED ... AS
// IDENTITY, and a table built from it numbers its rows differently: an
// identity declared START WITH 100 gives 1 first, and one declared START
// WITH 1000 INCREMENT BY -1 MAXVALUE 1000 cannot be created at all, since a
// descending sequence takes -1 as its largest value by default.
func (r *Reader) readIdentityOptions(ctx context.Context, schemaName string, columnsByTable map[string][]catalog.Column) error {
	if !r.caps.Has(capability.Sequences) || !r.caps.Has(capability.PostgresCatalogFunctions) || !holdsIdentity(columnsByTable) {
		return nil
	}
	rows, err := r.db.QueryContext(ctx, identityOptionsQuery, schemaName)
	if err != nil {
		return fmt.Errorf("failed to query identity options: %w", err)
	}
	defer rows.Close()
	var read []identityColumn
	for rows.Next() {
		var identity identityColumn
		sequence := &identity.sequence
		if err := rows.Scan(&identity.table, &identity.column, &identity.columnType, &identity.sequenceSchema,
			&identity.sequenceName, &sequence.start, &sequence.increment, &sequence.minValue, &sequence.maxValue,
			&sequence.cache, &sequence.cycle); err != nil {
			return fmt.Errorf("failed to scan identity options: %w", err)
		}
		read = append(read, identity)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("failed to iterate identity options: %w", err)
	}
	for _, identity := range read {
		if r.readsCacheScope(identity.sequence.cache) {
			perSession, err := r.cachesPerSession(ctx, identity.sequenceSchema, identity.sequenceName, identity.sequence.cache)
			if err != nil {
				return err
			}
			identity.sequence.cachePerSession = perSession
		}
		columns := columnsByTable[identity.table]
		for i := range columns {
			if columns[i].Name == identity.column && columns[i].IdentityGeneration != "" {
				columns[i].IdentityStart, columns[i].IdentityIncrement, columns[i].IdentityOptions =
					identity.sequence.options(identity.columnType, r.sequenceCacheFloor())
			}
		}
	}
	return nil
}

// identityColumn is a row of [identityOptionsQuery]: an identity column, its
// type, and the sequence behind it.
type identityColumn struct {
	table, column, columnType    string
	sequenceSchema, sequenceName string
	sequence                     identitySequence
}

// holdsIdentity reports whether a column of columnsByTable is an identity.
func holdsIdentity(columnsByTable map[string][]catalog.Column) bool {
	for _, columns := range columnsByTable {
		for _, column := range columns {
			if column.IdentityGeneration != "" {
				return true
			}
		}
	}
	return false
}

// sequenceCacheFloor is the cache a sequence the server's catalog reports
// takes by default.
func (r *Reader) sequenceCacheFloor() int64 {
	if r.dialect == platform.YugabyteDB {
		return yugabyteSequenceCacheFloor
	}
	return 1
}

// identitySequence is what pg_sequence holds for the sequence behind an
// identity column, and whether it caches per session
// ([Reader.cachesPerSession]).
type identitySequence struct {
	start, increment, minValue, maxValue, cache int64
	cycle, cachePerSession                      bool
}

// options spells seq the way an identity column declares it, for a
// column of columnType on a server whose sequences cache cacheFloor values by
// default. start and increment are each empty where it is 1. options is
// empty where nothing else differs from the default; otherwise it is the
// whole option list, start and increment included, as GENERATED ... AS
// IDENTITY (...) takes it.
//
// An ascending sequence takes 1 and the type's largest value as its bounds
// by default, and a descending one the type's smallest value and -1. The
// bounds come from the column's type rather than the sequence's: CockroachDB
// v26.4.1 types every identity sequence bigint, and gives a smallint column's
// sequence the bounds of smallint.
func (seq identitySequence) options(columnType string, cacheFloor int64) (start, increment, options string) {
	smallest, largest := integerBounds(columnType)
	minValue, maxValue := int64(1), largest
	if seq.increment < 0 {
		minValue, maxValue = smallest, -1
	}
	var clauses []string
	if seq.start != 1 {
		start = strconv.FormatInt(seq.start, 10)
		clauses = append(clauses, "START WITH "+start)
	}
	if seq.increment != 1 {
		increment = strconv.FormatInt(seq.increment, 10)
		clauses = append(clauses, "INCREMENT BY "+increment)
	}
	declared := len(clauses)
	if seq.minValue != minValue {
		clauses = append(clauses, "MINVALUE "+strconv.FormatInt(seq.minValue, 10))
	}
	if seq.maxValue != maxValue {
		clauses = append(clauses, "MAXVALUE "+strconv.FormatInt(seq.maxValue, 10))
	}
	switch {
	case seq.cache <= cacheFloor:
	case seq.cachePerSession:
		clauses = append(clauses, "PER SESSION CACHE "+strconv.FormatInt(seq.cache, 10))
	default:
		clauses = append(clauses, "CACHE "+strconv.FormatInt(seq.cache, 10))
	}
	if seq.cycle {
		clauses = append(clauses, "CYCLE")
	}
	if len(clauses) == declared {
		return start, increment, ""
	}
	return start, increment, strings.Join(clauses, " ")
}

// integerBounds is the smallest and the largest value of the integer type
// columnType names, as format_type spells it.
func integerBounds(columnType string) (smallest, largest int64) {
	switch columnType {
	case "smallint":
		return math.MinInt16, math.MaxInt16
	case "integer":
		return math.MinInt32, math.MaxInt32
	default:
		return math.MinInt64, math.MaxInt64
	}
}
