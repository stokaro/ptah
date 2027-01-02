// Package pgdataset is the PostgreSQL engine of the dataset loader in
// migration/internal/dataset: it reads a table's columns, unique indexes,
// foreign keys and sequences from the catalog, compares and checks values the
// way the server does, writes rows with parameterized multi-row INSERT
// statements, advances the sequences behind the written columns, and reads a
// parent column for a generated reference.
//
// Every statement runs in the transaction the loader holds, under session
// settings [Engine.Prepare] fixes, so a file reads the same way on every
// server. A value is bound as text and cast to the column's base type by its
// catalog name, which carries no length, precision or scale, and the column
// then applies its own as an insert applies it. An explicit cast to
// character(n), bit(n) or their arrays would cut a value to fit; an insert
// refuses it instead. A numeric or time column rounds on insert too, and some
// types round or reinterpret what they read whatever their modifier, so the
// loader asks [Engine.Changes] about every such column and refuses a value
// the column would change.
//
// No error this package returns carries the server's message, which quotes
// the value it could not take. A server error is reported by its SQLSTATE and
// the table, column, constraint and type it names, and a statement that
// fails on a value is retried on prefixes of its input, each in a savepoint,
// to find which value it was.
package pgdataset

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"slices"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"

	"ptah.run/core/platform"
	"ptah.run/migration/internal/dataset"
)

// Dialect is the dialect this engine serves.
const Dialect = platform.Postgres

// maxParameters is the most bind parameters one PostgreSQL statement takes.
const maxParameters = 65535

// maxBatchRows bounds the rows of one INSERT statement.
const maxBatchRows = 1000

// Engine is the PostgreSQL dataset engine.
type Engine struct{}

// kinds classifies the built-in types the generators and masks recognize, by
// pg_type.typname of the column's base type. An array or any other type has
// no kind.
var kinds = map[string]dataset.Kind{
	"int2": dataset.KindInteger, "int4": dataset.KindInteger, "int8": dataset.KindInteger,
	"numeric": dataset.KindNumeric, "float4": dataset.KindNumeric, "float8": dataset.KindNumeric,
	"text": dataset.KindText, "varchar": dataset.KindText, "bpchar": dataset.KindText,
	"bool":      dataset.KindBoolean,
	"date":      dataset.KindDate,
	"timestamp": dataset.KindTimestamp, "timestamptz": dataset.KindTimestamp,
	"uuid": dataset.KindUUID,
	"json": dataset.KindJSON, "jsonb": dataset.KindJSON,
}

// prepareQuery fixes the session settings a load reads values under, each
// local to the load's transaction. TimeZone decides the instant a timestamp
// with time zone written without an offset names; DateStyle the order of a
// date's fields; IntervalStyle how an interval's signs read; lc_monetary the
// decimal point and digits of money; extra_float_digits that a float reads
// back as the shortest text that names it, which the float check compares
// with.
const prepareQuery = `SELECT set_config('TimeZone', 'UTC', true), set_config('DateStyle', 'ISO, MDY', true),
	set_config('IntervalStyle', 'postgres', true), set_config('lc_monetary', 'C', true),
	set_config('extra_float_digits', '1', true), set_config('standard_conforming_strings', 'on', true)`

// Prepare implements dataset.Engine.
func (Engine) Prepare(ctx context.Context, tx *sql.Tx) error {
	_, err := tx.ExecContext(ctx, prepareQuery)
	return withoutValues(err)
}

// Redact implements dataset.Engine.
func (Engine) Redact(err error) error { return withoutValues(err) }

// Finish implements dataset.Engine. A deferred constraint or constraint
// trigger runs now rather than at commit.
func (Engine) Finish(ctx context.Context, tx *sql.Tx) error {
	_, err := tx.ExecContext(ctx, "SET CONSTRAINTS ALL IMMEDIATE")
	return withoutValues(err)
}

// serverError is a statement the server refused, without the server's
// message, detail or hint: each can quote the value it could not take.
type serverError struct {
	code                                string
	table, column, constraint, dataType string
}

func (e *serverError) Error() string {
	var b strings.Builder
	b.WriteString("the server refused it with SQLSTATE ")
	b.WriteString(e.code)
	for _, name := range []struct{ label, value string }{
		{"table", e.table}, {"column", e.column}, {"constraint", e.constraint}, {"type", e.dataType},
	} {
		if name.value != "" {
			fmt.Fprintf(&b, ", %s %s", name.label, name.value)
		}
	}
	return b.String()
}

// withoutValues returns err with every server message removed. It is the one
// place this package lets a driver error pass: an error that did not come
// from the server, such as a closed connection or a canceled context, carries
// no value and is returned as it is.
func withoutValues(err error) error {
	var server *pgconn.PgError
	if !errors.As(err, &server) {
		return err
	}
	return &serverError{
		code: server.Code, table: server.TableName, column: server.ColumnName,
		constraint: server.ConstraintName, dataType: server.DataTypeName,
	}
}

// valueFailure reports a server error a single value can cause: a data
// exception, an integrity constraint, a check option, or an exception a
// trigger raised. Another failure, such as a missing privilege, is the
// statement's, and no value is named for it.
func valueFailure(err error) bool {
	var server *serverError
	if !errors.As(err, &server) || len(server.code) < 2 {
		return false
	}
	return slices.Contains([]string{"22", "23", "44", "P0"}, server.code[:2])
}

// The statements around one that runs under a savepoint.
const (
	savepoint = "SAVEPOINT ptah_dataset"
	rollback  = "ROLLBACK TO SAVEPOINT ptah_dataset"
	release   = "RELEASE SAVEPOINT ptah_dataset"
)

// attempt runs one statement under a savepoint and keeps what it did. A
// failure rolls back to the savepoint, so the transaction stays usable to
// find the value at fault.
func attempt(ctx context.Context, tx *sql.Tx, run func() error) error {
	return underSavepoint(ctx, tx, run, release)
}

// probe runs one statement under a savepoint and rolls back whatever it did.
func probe(ctx context.Context, tx *sql.Tx, run func() error) error {
	return underSavepoint(ctx, tx, run, rollback, release)
}

// underSavepoint runs run under a savepoint, then the statements given when
// it succeeded, or a rollback to the savepoint when it failed.
func underSavepoint(ctx context.Context, tx *sql.Tx, run func() error, succeeded ...string) error {
	if _, err := tx.ExecContext(ctx, savepoint); err != nil {
		return withoutValues(err)
	}
	failure := withoutValues(run())
	end := succeeded
	if failure != nil {
		end = []string{rollback, release}
	}
	for _, statement := range end {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return errors.Join(failure, withoutValues(err))
		}
	}
	return failure
}

// sameFailure reports whether err is the failure want: the same SQLSTATE,
// and the same table, column, constraint and type wherever the server names
// one. A statement over many values reports one failure, and a prefix of it
// can fail on another value with another one: a value the server cannot read
// fails before a CHECK constraint is tested, whatever their order.
func sameFailure(err, want error) bool {
	var got, wanted *serverError
	return errors.As(err, &got) && errors.As(want, &wanted) && *got == *wanted
}

// finding is what locate settled on: the value at index failed with err, or,
// with index -1, a value among the first n did, or none did and err is the
// statement's.
type finding struct {
	index, n int
	err      error
}

// locateRounds bounds the searches locate runs: one for the statement's
// failure and one for each other failure a confirming run meets.
const locateRounds = 3

// locate finds the value a statement over n values failed on: the first k
// whose prefix of k values fails with the same failure, found by halving,
// each try under a savepoint it rolls back. A prefix that fails another way
// stops before the value, because a statement reports the failure of the
// value the server meets first, and the whole statement reported this one.
// Halving costs about log2(n) statements, run only on a failure.
//
// The prefix it settles on runs once more, and its last value is named only
// when that fails the same way again, which makes a failure that comes and
// goes, as a trigger's can, less likely to be pinned on a value that did not
// cause it. It can still be: a failure that repeats at another value is named
// there, and one whose SQLSTATE changes between runs moves the halving past
// its value, so a later value is named. When the prefix fails another way,
// that failure is searched for in the prefix and reported in place of the
// first, for at most locateRounds searches. When the last search ends
// without a value, or its prefix passes, the finding names the values of the
// prefix searched last: the statement's for the first search, a shorter one
// after. Where two values fail only together, the value named is the later
// one.
func locate(ctx context.Context, tx *sql.Tx, n int, failure error, try func(k int) error) finding {
	for range locateRounds {
		if !valueFailure(failure) || n == 0 {
			return finding{index: -1, n: n, err: failure}
		}
		high, settled := bisect(ctx, tx, n, failure, try)
		if !settled {
			return finding{index: -1, n: n, err: failure}
		}
		again := probe(ctx, tx, func() error { return try(high) })
		switch {
		case sameFailure(again, failure):
			return finding{index: high - 1, n: n, err: failure}
		case !valueFailure(again):
			return finding{index: -1, n: n, err: failure}
		}
		n, failure = high, again
	}
	return finding{index: -1, n: n, err: failure}
}

// bisect returns the shortest prefix of the n values that fails with
// failure, assuming the whole statement does and that a value fails the same
// way on every run; a failure whose SQLSTATE changes between runs moves it
// past the value. It reports false when a try fails for a reason no value
// causes, which leaves the value unknown.
func bisect(ctx context.Context, tx *sql.Tx, n int, failure error, try func(k int) error) (int, bool) {
	low, high := 1, n
	for low < high {
		middle := low + (high-low)/2
		err := probe(ctx, tx, func() error { return try(middle) })
		switch {
		case sameFailure(err, failure):
			high = middle
		case err != nil && !valueFailure(err):
			return 0, false
		default:
			low = middle + 1
		}
	}
	return high, true
}

// located wraps what locate found as a [dataset.RowError] counted from first:
// the value at its index, or the first n values when it names none.
func located(found finding, first int) error {
	if found.index < 0 {
		return &dataset.RowError{
			First: first, Last: first + found.n - 1, Statement: !valueFailure(found.err), Err: found.err,
		}
	}
	return &dataset.RowError{First: first + found.index, Last: first + found.index, Err: found.err}
}

// Describe implements dataset.Engine. The name is read the way SQL reads a
// table name: an unquoted name folds to lower case, and search_path resolves
// one without a schema.
func (Engine) Describe(ctx context.Context, tx *sql.Tx, name string) (dataset.Table, error) {
	var oid int64
	var table dataset.Table
	err := tx.QueryRowContext(ctx, `SELECT c.oid, quote_ident(n.nspname) || '.' || quote_ident(c.relname)
		FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE c.oid = to_regclass($1) AND c.relkind IN ('r', 'p')`, name).Scan(&oid, &table.Name)
	if errors.Is(err, sql.ErrNoRows) {
		return dataset.Table{}, &dataset.NoTableError{Name: name}
	}
	if err != nil {
		return dataset.Table{}, fmt.Errorf("find table %s: %w", name, withoutValues(err))
	}
	if table.Columns, err = columns(ctx, tx, oid); err != nil {
		return dataset.Table{}, fmt.Errorf("read the columns of %s: %w", table.Name, withoutValues(err))
	}
	if err = sequences(ctx, tx, oid, table.Columns); err != nil {
		return dataset.Table{}, fmt.Errorf("read the sequences of %s: %w", table.Name, withoutValues(err))
	}
	if table.Keys, err = keys(ctx, tx, oid); err != nil {
		return dataset.Table{}, fmt.Errorf("read the unique indexes of %s: %w", table.Name, withoutValues(err))
	}
	if table.ForeignKeys, err = foreignKeys(ctx, tx, oid); err != nil {
		return dataset.Table{}, fmt.Errorf("read the foreign keys of %s: %w", table.Name, withoutValues(err))
	}
	return table, nil
}

// columnsQuery reads each column with its base type: the type below every
// domain, and for an array the array of its element's base type. The chain
// walks from the column's type, or its element's, through each domain to the
// type it is over, and keeps the first type modifier on the way, which is the
// one that applies. The cast type is the base type's catalog name, which
// carries no modifier, where format_type spells character and bit without one
// as character(1) and bit(1).
//
// A column is NOT NULL when it says so or when a domain anywhere on the chain
// does; a domain over an array's element constrains the element, not the
// column. Its default is its own, or else its type's: CREATE DOMAIN copies the
// default of the domain it is over, and an insert reads only the column's type,
// so a nested domain whose default was dropped has none. A default that is a
// NULL constant, such as a column's DEFAULT NULL over a domain with a default,
// counts as no default, since leaving the column out writes NULL.
const columnsQuery = `SELECT a.attname, format_type(a.atttypid, a.atttypmod),
		quote_ident(cn.nspname) || '.' || quote_ident(ct.typname),
		bt.typname, s.element,
		COALESCE(b.typmod, -1),
		COALESCE(quote_ident(lnsp.nspname) || '.' || quote_ident(l.collname), ''),
		NOT COALESCE(l.collisdeterministic, true),
		a.attnotnull OR (NOT s.element AND b.no_null),
		a.attgenerated <> '' OR a.attidentity <> '' OR COALESCE(def.expr !~ '^NULL(::[^'']*)?$', false),
		a.attidentity <> '' OR COALESCE(def.expr LIKE 'nextval(%', false),
		a.attidentity = 'a',
		a.attgenerated <> '',
		COALESCE((SELECT json_agg(e.enumlabel ORDER BY e.enumsortorder) FROM pg_enum e WHERE e.enumtypid = bt.oid), '[]')::text
	FROM pg_attribute a
	JOIN pg_type t ON t.oid = a.atttypid
	CROSS JOIN LATERAL (SELECT t.typcategory = 'A' AND t.typelem <> 0 AS element) s
	CROSS JOIN LATERAL (
		WITH RECURSIVE chain(oid, typmod, depth, no_null) AS (
			SELECT CASE WHEN s.element THEN t.typelem ELSE t.oid END, a.atttypmod, 0, false
			UNION ALL
			SELECT ty.typbasetype, ty.typtypmod, chain.depth + 1, ty.typnotnull
			FROM chain JOIN pg_type ty ON ty.oid = chain.oid
			WHERE ty.typtype = 'd'
		)
		SELECT (array_agg(chain.oid ORDER BY chain.depth DESC))[1] AS base,
			(array_agg(chain.typmod ORDER BY chain.depth) FILTER (WHERE chain.typmod >= 0))[1] AS typmod,
			bool_or(chain.no_null) AS no_null
		FROM chain
	) b
	JOIN pg_type bt ON bt.oid = b.base
	JOIN pg_type ct ON ct.oid = CASE WHEN s.element AND bt.typarray <> 0 THEN bt.typarray
		WHEN s.element THEN t.oid ELSE bt.oid END
	JOIN pg_namespace cn ON cn.oid = ct.typnamespace
	LEFT JOIN pg_collation l ON l.oid = a.attcollation
	LEFT JOIN pg_namespace lnsp ON lnsp.oid = l.collnamespace
	LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
	CROSS JOIN LATERAL (SELECT CASE WHEN a.atthasdef THEN pg_get_expr(d.adbin, d.adrelid)
		ELSE pg_get_expr(t.typdefaultbin, 0) END AS expr) def
	WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped
	ORDER BY a.attnum`

func columns(ctx context.Context, tx *sql.Tx, oid int64) ([]dataset.Column, error) {
	rows, err := tx.QueryContext(ctx, columnsQuery, oid)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []dataset.Column
	for rows.Next() {
		var column dataset.Column
		var base string
		var element bool
		var typmod int
		var labels string
		if err := rows.Scan(&column.Name, &column.Type, &column.CastType, &base, &element, &typmod, &column.Collation,
			&column.Nondeterministic, &column.NotNull, &column.HasDefault, &column.UniqueDefault,
			&column.GeneratedAlways, &column.Computed, &labels); err != nil {
			return nil, err
		}
		if !element {
			column.Kind = kinds[base]
			column.Float32, column.Float64 = base == "float4", base == "float8"
			if err := json.Unmarshal([]byte(labels), &column.Labels); err != nil {
				return nil, fmt.Errorf("read the labels of column %s: %w", column.Name, err)
			}
			if len(column.Labels) > 0 {
				column.Kind = dataset.KindEnum
			}
		}
		column.Bounded = typmod >= 0
		column.BlankPadded = base == "bpchar" && !element
		column.Rewrites = len(rewrites(baseOf(column).name)) > 0
		switch {
		case (base == "varchar" || base == "bpchar") && !element && typmod > varHeader:
			column.MaxLength = typmod - varHeader
		case base == "numeric" && typmod >= varHeader:
			column.Precision, column.Scale = (typmod-varHeader)>>16&0xffff, numericScale(typmod)
		}
		result = append(result, column)
	}
	return result, rows.Err()
}

// varHeader is the length header PostgreSQL adds to the type modifier of a
// character or numeric type.
const varHeader = 4

// numericScale decodes the scale of a numeric type modifier. The low 11 bits
// hold it as a signed number, which reads the same as the 16 bits an older
// server writes for every scale from 0 to 1000.
func numericScale(typmod int) int {
	return ((typmod-varHeader)&0x7ff ^ 0x400) - 0x400
}

// sequencesQuery reads the sequences that number each column: one the column
// owns, as a serial column (dependency type a) or an identity column (i)
// does, and one its default expression depends on, as a DEFAULT nextval(...)
// on a sequence another column owns does. A column without a default of its
// own takes its type's, so a sequence its domain's default depends on numbers
// it too. The server records that dependency on every domain that carries
// the default, a domain over one whose default it copied included, so the
// column's own type is the only one to read; a column whose own default
// replaces the domain's, DEFAULT NULL among them, takes none of it.
const sequencesQuery = `SELECT a.attname, quote_ident(sn.nspname) || '.' || quote_ident(sc.relname),
		format_type(s.seqtypid, NULL), s.seqincrement > 0, s.seqmin, s.seqmax
	FROM pg_attribute a
	CROSS JOIN LATERAL (
		SELECT d.objid AS seq FROM pg_depend d
		WHERE d.classid = 'pg_class'::regclass AND d.refclassid = 'pg_class'::regclass
			AND d.refobjid = a.attrelid AND d.refobjsubid = a.attnum AND d.deptype IN ('a', 'i')
		UNION
		SELECT d.refobjid FROM pg_attrdef ad
		JOIN pg_depend d ON d.classid = 'pg_attrdef'::regclass AND d.objid = ad.oid
			AND d.refclassid = 'pg_class'::regclass
		WHERE ad.adrelid = a.attrelid AND ad.adnum = a.attnum
		UNION
		SELECT d.refobjid FROM pg_depend d
		WHERE NOT a.atthasdef AND d.classid = 'pg_type'::regclass AND d.objid = a.atttypid
			AND d.refclassid = 'pg_class'::regclass
	) x
	JOIN pg_class sc ON sc.oid = x.seq AND sc.relkind = 'S'
	JOIN pg_namespace sn ON sn.oid = sc.relnamespace
	JOIN pg_sequence s ON s.seqrelid = sc.oid
	WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped
	ORDER BY a.attnum, 2`

func sequences(ctx context.Context, tx *sql.Tx, oid int64, columns []dataset.Column) error {
	rows, err := tx.QueryContext(ctx, sequencesQuery, oid)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		var sequence dataset.Sequence
		if err := rows.Scan(&name, &sequence.Name, &sequence.Type, &sequence.Ascending, &sequence.Min, &sequence.Max); err != nil {
			return err
		}
		if index := slices.IndexFunc(columns, func(column dataset.Column) bool { return column.Name == name }); index >= 0 {
			columns[index].Sequences = append(columns[index].Sequences, sequence)
		}
	}
	return rows.Err()
}

// keysQuery reads each unique index with its key columns, leaving out the
// INCLUDE columns past indnkeyatts, and the collation the index compares each
// column under where it is not the column's own.
const keysQuery = `SELECT i.indexrelid, ic.relname, i.indisprimary,
		i.indexprs IS NOT NULL OR i.indpred IS NOT NULL, COALESCE(a.attname, ''),
		CASE WHEN k.coll <> 0 AND k.coll <> a.attcollation
			THEN quote_ident(lnsp.nspname) || '.' || quote_ident(l.collname) ELSE '' END,
		NOT COALESCE(l.collisdeterministic, true)
	FROM pg_index i
	JOIN pg_class ic ON ic.oid = i.indexrelid
	CROSS JOIN LATERAL unnest(i.indkey::int2[], i.indcollation::oid[]) WITH ORDINALITY AS k(attnum, coll, ord)
	LEFT JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
	LEFT JOIN pg_collation l ON l.oid = k.coll
	LEFT JOIN pg_namespace lnsp ON lnsp.oid = l.collnamespace
	WHERE i.indrelid = $1 AND i.indisunique AND k.ord <= i.indnkeyatts
	ORDER BY ic.relname, k.ord`

func keys(ctx context.Context, tx *sql.Tx, oid int64) ([]dataset.Key, error) {
	rows, err := tx.QueryContext(ctx, keysQuery, oid)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []dataset.Key
	var previous int64 = -1
	for rows.Next() {
		var index int64
		var key dataset.Key
		var column, collation string
		var nondeterministic bool
		if err := rows.Scan(&index, &key.Name, &key.Primary, &key.Conditional, &column, &collation, &nondeterministic); err != nil {
			return nil, err
		}
		if index != previous {
			result = append(result, key)
			previous = index
		}
		last := &result[len(result)-1]
		last.Nondeterministic = last.Nondeterministic || nondeterministic
		if column != "" {
			last.Columns = append(last.Columns, column)
			last.Collations = append(last.Collations, collation)
		}
	}
	return result, rows.Err()
}

func foreignKeys(ctx context.Context, tx *sql.Tx, oid int64) ([]dataset.ForeignKey, error) {
	rows, err := tx.QueryContext(ctx, `SELECT con.oid, con.conname, ca.attname,
			quote_ident(pn.nspname) || '.' || quote_ident(pc.relname), pa.attname
		FROM pg_constraint con
		JOIN pg_class pc ON pc.oid = con.confrelid
		JOIN pg_namespace pn ON pn.oid = pc.relnamespace
		CROSS JOIN LATERAL unnest(con.conkey, con.confkey) WITH ORDINALITY AS k(child, parent, ord)
		JOIN pg_attribute ca ON ca.attrelid = con.conrelid AND ca.attnum = k.child
		JOIN pg_attribute pa ON pa.attrelid = con.confrelid AND pa.attnum = k.parent
		WHERE con.contype = 'f' AND con.conrelid = $1
		ORDER BY con.conname, con.oid, k.ord`, oid)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []dataset.ForeignKey
	var previous int64 = -1
	for rows.Next() {
		var constraint int64
		var key dataset.ForeignKey
		var column, parentColumn string
		if err := rows.Scan(&constraint, &key.Name, &column, &key.Parent, &parentColumn); err != nil {
			return nil, err
		}
		if constraint != previous {
			result = append(result, key)
			previous = constraint
		}
		last := &result[len(result)-1]
		last.Columns = append(last.Columns, column)
		last.ParentColumns = append(last.ParentColumns, parentColumn)
	}
	return result, rows.Err()
}

// typed casts a text expression to the column's base type, under the
// column's collation where it has one.
func typed(expression string, column dataset.Column) string {
	cast := "CAST(" + expression + " AS " + column.CastType + ")"
	if column.Collation != "" {
		cast += " COLLATE " + column.Collation
	}
	return cast
}

// Classes implements dataset.Engine. The server ranks the tuples by the
// columns' ordering, whose ties are exactly the values the column's equality
// holds equal: two spellings of one number, two character values that differ
// in trailing spaces, two strings a nondeterministic collation equates.
func (Engine) Classes(ctx context.Context, tx *sql.Tx, columns []dataset.Column, tuples [][]string) ([]int64, error) {
	if len(tuples) == 0 || len(columns) == 0 {
		return nil, nil
	}
	names := make([]string, len(columns))
	parameters := make([]string, len(columns))
	orders := make([]string, len(columns))
	for i, column := range columns {
		names[i] = "c" + strconv.Itoa(i)
		parameters[i] = "$" + strconv.Itoa(i+1) + "::text[]"
		orders[i] = typed(names[i], column)
	}
	query := strings.Join([]string{
		"SELECT dense_rank() OVER (ORDER BY ", strings.Join(orders, ", "), ") FROM unnest(",
		strings.Join(parameters, ", "), ") WITH ORDINALITY AS v(", strings.Join(names, ", "), ", i) ORDER BY i",
	}, "")
	arrays := func(k int) []any {
		arrays := make([]any, len(columns))
		for i := range columns {
			values := make([]string, k)
			for j, tuple := range tuples[:k] {
				values[j] = tuple[i]
			}
			arrays[i] = values
		}
		return arrays
	}
	var classes []int64
	failure := attempt(ctx, tx, func() error {
		var err error
		classes, err = scanInts[int64](tx.QueryContext(ctx, query, arrays(len(tuples))...))
		return err
	})
	if failure != nil {
		found := locate(ctx, tx, len(tuples), failure, func(k int) error {
			_, err := scanInts[int64](tx.QueryContext(ctx, query, arrays(k)...))
			return err
		})
		return nil, located(found, 0)
	}
	return classes, nil
}

// scanInts reads one integer column of every row a query returns.
func scanInts[T int | int64](rows *sql.Rows, err error) ([]T, error) {
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []T
	for rows.Next() {
		var value T
		if err := rows.Scan(&value); err != nil {
			return nil, err
		}
		result = append(result, value)
	}
	return result, rows.Err()
}

// rule is one way a column can store a value other than the one written: a
// condition on the value's text x, and the reason a refusal gives. A rule
// may name the column's type, and never the value.
type rule struct {
	condition func(x string) string
	reason    string
}

// rewrites lists the rules a base type's input breaks whatever the column's
// modifier, by pg_type.typname. Each was measured on PostgreSQL 13 and 18
// under the settings [Engine.Prepare] fixes: money rounds 1.005 to 1.01,
// real reads 1.00000001 as 1, a time type rounds a seventh fractional digit,
// an interval rounds a fraction of a unit to whole microseconds and a
// fraction of a year to whole months, a timestamp without time zone drops an
// offset and a date a time of day, name keeps 63 bytes, "char" one, and the
// words now, today, tomorrow and yesterday read the clock.
func rewrites(base string) []rule {
	clock := rule{
		condition: func(x string) string { return x + ` ~* '\m(now|today|tomorrow|yesterday)\M'` },
		reason:    "it names a moment the clock decides when the row is written",
	}
	microseconds := rule{
		condition: func(x string) string { return x + ` ~ '\.[0-9]{6}[0-9]*[1-9]'` },
		reason:    "the type keeps six fractional digits of a second",
	}
	switch base {
	case "float4", "float8":
		return []rule{floatRule(base)}
	case "money":
		return []rule{{
			condition: func(x string) string { return x + ` ~ '\.[0-9]{2}[0-9]*[1-9]'` },
			reason:    "money keeps two decimal digits",
		}}
	case "timestamp":
		return []rule{clock, microseconds, {
			condition: func(x string) string {
				return "CAST(" + x + " AS timestamptz) AT TIME ZONE 'UTC' IS DISTINCT FROM CAST(" + x + " AS timestamp)"
			},
			reason: "a timestamp without time zone drops the time zone it names",
		}}
	case "time":
		return []rule{clock, microseconds, {
			condition: func(x string) string {
				return "CAST(" + x + " AS timetz) IS DISTINCT FROM CAST(CAST(" + x + " AS time) AS timetz)"
			},
			reason: "a time without time zone drops the time zone it names",
		}}
	case "timestamptz", "timetz":
		return []rule{clock, microseconds}
	case "interval":
		return []rule{{
			condition: intervalFractions,
			reason: "the type rounds a fraction of a unit to whole microseconds, " +
				"and a fraction of a year, a decade, a century or a millennium to whole months",
		}}
	case "date":
		return dateRules(clock)
	case "name":
		return []rule{{
			condition: func(x string) string {
				return "octet_length(" + x + ") > CAST(current_setting('max_identifier_length') AS integer)"
			},
			reason: "the type keeps the first 63 bytes",
		}}
	case "char":
		return []rule{{
			condition: func(x string) string { return `CAST(CAST(` + x + ` AS "char") AS text) IS DISTINCT FROM ` + x },
			reason:    `the type "char" keeps one byte`,
		}}
	}
	return nil
}

// floatRule refuses a value a binary float type stores as another number. A
// float stores the binary number nearest the decimal written, and the value
// is kept when that number, written with as many significant digits as the
// decimal has, gives the decimal back: 0.10000000000000001 is the double
// 0.1 names, while 1.00000001 is not the real 1 reads back as. The shortest
// text that reads back as the stored number answers most values without
// to_char, whose EEEE form prints the stored number's exact digits.
func floatRule(name string) rule {
	return rule{
		condition: func(x string) string {
			parsed := "CAST(" + x + " AS " + name + ")"
			written := "CAST(" + x + " AS numeric)"
			digits := "length(rtrim(ltrim(replace(CAST(abs(" + written + ") AS text), '.', ''), '0'), '0'))"
			return "CASE WHEN " + parsed + " IN ('Infinity', '-Infinity', 'NaN') THEN false" +
				" WHEN CAST(CAST(" + parsed + " AS text) AS numeric) = " + written + " THEN false" +
				" ELSE CAST(to_char(" + parsed + ", '9.' || repeat('9', GREATEST(" + digits + ", 1) - 1) || 'EEEE')" +
				" AS numeric) <> " + written + " END"
		},
		reason: "the type stores the nearest binary number, which reads back as another one",
	}
}

// The range of timestamp, which the date rule casts through; a date reaches
// further.
const timestampDates = "BETWEEN '4714-11-24 BC' AND '294276-12-31'"

// dateRules refuses a date that names a moment the clock decides, and one
// that names a time of day, which a date drops. The time of day is read by
// casting to timestamp, whose range ends at the year 294276 where a date's
// runs on; past it the rule cannot read the time and accepts only the plain
// form the server writes, YYYY-MM-DD, and infinity.
func dateRules(clock rule) []rule {
	return []rule{clock, {
		condition: func(x string) string {
			parsed := "CAST(" + x + " AS date)"
			return "CASE WHEN " + parsed + " " + timestampDates + " THEN CAST(" + x +
				" AS timestamp) IS DISTINCT FROM CAST(" + parsed + " AS timestamp) ELSE false END"
		},
		reason: "a date drops the time of day it names",
	}, {
		condition: func(x string) string {
			parsed := "CAST(" + x + " AS date)"
			return "CASE WHEN " + parsed + " " + timestampDates + " OR " + parsed +
				" IN ('infinity', '-infinity') THEN false ELSE btrim(" + x + ") <> CAST(" + parsed + " AS text) END"
		},
		reason: "past the year 294276 a date is checked only in the form YYYY-MM-DD, " +
			"because the time of day it could name cannot be read there",
	}}
}

// intervalFractions is the condition that an interval's text writes a
// fraction the type rounds: each number with a fraction, times the
// microseconds of the unit after it, or the months of a year, a decade, a
// century or a millennium, must be whole. A number with no unit after it, or
// a time's seconds, counts as seconds, and an ISO 8601 interval's designators
// name its units, M a month before T and a minute after it. A unit the rule
// does not know keeps no fraction at all.
func intervalFractions(x string) string {
	iso := x + ` ~ '^\s*[-+]?P'`
	return `EXISTS (SELECT 1 FROM (
		SELECT m[1], lower(left(m[2], 10)) FROM regexp_matches(CASE WHEN ` + iso + ` THEN '' ELSE ` + x + ` END,
			'([0-9]*\.[0-9]+)\s*([A-Za-z]*)', 'g') AS r(m)
		UNION ALL SELECT m[1], 'iso date ' || m[2] FROM regexp_matches(CASE WHEN ` + iso + ` THEN split_part(` + x +
		`, 'T', 1) ELSE '' END, '([0-9]*\.[0-9]+)([A-Z]?)', 'g') AS r(m)
		UNION ALL SELECT m[1], 'iso time ' || m[2] FROM regexp_matches(CASE WHEN ` + iso + ` THEN split_part(` + x +
		`, 'T', 2) ELSE '' END, '([0-9]*\.[0-9]+)([A-Z]?)', 'g') AS r(m)
	) AS f(number, unit) WHERE mod(CAST(f.number AS numeric) * CASE
		WHEN f.unit IN ('', 'ago', 's', 'sec', 'secs', 'second', 'seconds', 'iso time S', 'iso time ') THEN 1000000
		WHEN f.unit IN ('us', 'usec', 'usecs', 'usecond', 'useconds', 'microsecon') THEN 1
		WHEN f.unit IN ('ms', 'msec', 'msecs', 'msecond', 'mseconds', 'millisecon') THEN 1000
		WHEN f.unit IN ('m', 'min', 'mins', 'minute', 'minutes', 'iso time M') THEN 60000000
		WHEN f.unit IN ('h', 'hr', 'hrs', 'hour', 'hours', 'iso time H') THEN 3600000000
		WHEN f.unit IN ('d', 'day', 'days', 'iso date D') THEN 86400000000
		WHEN f.unit IN ('w', 'week', 'weeks', 'iso date W') THEN 604800000000
		WHEN f.unit IN ('mon', 'mons', 'month', 'months', 'iso date M') THEN 2592000000000
		WHEN f.unit IN ('y', 'yr', 'yrs', 'year', 'years', 'iso date Y') THEN 12
		WHEN f.unit IN ('dec', 'decs', 'decade', 'decades') THEN 120
		WHEN f.unit IN ('c', 'cent', 'century', 'centuries') THEN 1200
		WHEN f.unit IN ('mil', 'mils', 'millennia', 'millennium') THEN 12000
		ELSE 1 END, 1) <> 0)`
}

// rules lists every rule Changes applies to a column: its modifier, its base
// type's input, and the range of each sequence that numbers it.
func rules(column dataset.Column, base baseType) []rule {
	var result []rule
	if column.Bounded {
		result = append(result, rule{
			condition: func(x string) string {
				parsed := "CAST(" + x + " AS " + column.CastType + ")"
				return parsed + " IS DISTINCT FROM CAST(" + parsed + " AS " + column.Type + ")"
			},
			reason: "type " + column.Type + " would store it rounded, cut or padded",
		})
	}
	for _, each := range rewrites(base.name) {
		if !base.element {
			result = append(result, rule{condition: each.condition, reason: "type " + column.Type + ": " + each.reason})
			continue
		}
		// An array is checked element by element, on the text of each
		// element as the array literal writes it.
		condition := each.condition
		result = append(result, rule{
			condition: func(x string) string {
				return "EXISTS (SELECT 1 FROM unnest(CAST(" + x + " AS text[])) AS e(x) WHERE e.x IS NOT NULL AND (" +
					condition("e.x") + "))"
			},
			reason: "type " + column.Type + ", an element: " + each.reason,
		})
	}
	if column.Kind == dataset.KindInteger {
		for _, sequence := range column.Sequences {
			comparison, end, bound := " > ", "largest", sequence.Max
			if !sequence.Ascending {
				comparison, end, bound = " < ", "smallest", sequence.Min
			}
			result = append(result, rule{
				condition: func(x string) string {
					return "CAST(" + x + " AS " + column.CastType + ")" + comparison + strconv.FormatInt(bound, 10)
				},
				reason: fmt.Sprintf("it lies past %d, the %s value of sequence %s of type %s, which numbers the column",
					bound, end, sequence.Name, sequence.Type),
			})
		}
	}
	return result
}

// Changes implements dataset.Engine. A value changes when the column's
// type, applied with its length, precision or scale, gives a value its
// equality holds different from the value parsed without them; when its base
// type's input rounds or reinterprets it; or when it lies past the end of a
// sequence that numbers the column. Padding a character value to its length
// is no change, because character comparison ignores trailing spaces;
// padding a bit string is one. A value the column's type cannot read is
// refused with the server's error, located to the value.
func (Engine) Changes(ctx context.Context, tx *sql.Tx, column dataset.Column, values []string) ([]dataset.Change, error) {
	if len(values) == 0 {
		return nil, nil
	}
	checks := rules(column, baseOf(column))
	if len(checks) == 0 {
		return nil, nil
	}
	// The value is parsed first, so a value its type cannot read fails as
	// its insert would, with the server's SQLSTATE, rather than on a rule
	// that reads its text: "2.5e1 seconds" is no interval, not a fraction.
	cases := make([]string, 0, len(checks)+1)
	cases = append(cases, "WHEN CAST(v.value AS "+column.CastType+") IS NULL THEN NULL")
	for i, check := range checks {
		cases = append(cases, "WHEN "+check.condition("v.value")+" THEN "+strconv.Itoa(i))
	}
	query := strings.Join([]string{
		"SELECT c.i, c.r FROM (SELECT v.i, CASE ", strings.Join(cases, " "),
		" END AS r FROM unnest($1::text[]) WITH ORDINALITY AS v(value, i)) c WHERE c.r IS NOT NULL ORDER BY c.i",
	}, "")
	var changes []dataset.Change
	run := func(k int) error {
		rows, err := tx.QueryContext(ctx, query, values[:k])
		if err != nil {
			return err
		}
		defer rows.Close()
		changes = changes[:0]
		for rows.Next() {
			var ordinal, reason int
			if err := rows.Scan(&ordinal, &reason); err != nil {
				return err
			}
			changes = append(changes, dataset.Change{Index: ordinal - 1, Reason: checks[reason].reason})
		}
		return rows.Err()
	}
	if failure := attempt(ctx, tx, func() error { return run(len(values)) }); failure != nil {
		return nil, located(locate(ctx, tx, len(values), failure, run), 0)
	}
	return changes, nil
}

// baseType is a column's built-in base type, by pg_type.typname, and whether
// the column is an array of it.
type baseType struct {
	name    string
	element bool
}

// baseOf reads a column's built-in base type back from the cast type the
// catalog gave: the base type, or for an array the base type's array, which
// pg_catalog names after the element with a leading underscore. A type
// outside pg_catalog has no rules, and an empty name.
func baseOf(column dataset.Column) baseType {
	schema, name, _ := strings.Cut(column.CastType, ".")
	if schema != "pg_catalog" {
		return baseType{}
	}
	name = strings.Trim(name, `"`)
	if element, found := strings.CutPrefix(name, "_"); found {
		return baseType{name: element, element: true}
	}
	return baseType{name: name}
}

// The savepoint a table's rows are written under.
const (
	tableSavepoint = "SAVEPOINT ptah_dataset_table"
	tableRollback  = "ROLLBACK TO SAVEPOINT ptah_dataset_table"
	tableRelease   = "RELEASE SAVEPOINT ptah_dataset_table"
)

// Insert implements dataset.Engine. An identity column GENERATED ALWAYS that
// the dataset writes takes its value with OVERRIDING SYSTEM VALUE, as pg_dump
// writes it, and [Engine.Advance] moves its sequence past the loaded rows.
//
// The rows are written under one savepoint per table, and each statement runs
// without one of its own. A subtransaction that writes keeps an entry in the
// backend's cache of subtransaction IDs until the transaction ends, and past
// 64 the cache overflows: every snapshot taken on the server, and on its
// standbys, then reads pg_subtrans until the load commits. A savepoint per
// statement overflows it after 64 statements; one per table keeps it at the
// number of tables.
//
// The rows stored are the ones the server counts for each statement. It leaves
// out a row for which a BEFORE trigger returns NULL and one a rule discards. It
// counts a row a rule stores in another table and one an AFTER trigger deletes.
func (Engine) Insert(ctx context.Context, tx *sql.Tx, table dataset.Table, columns []string,
	batches iter.Seq2[[][]sql.NullString, error],
) (int, error) {
	statement, err := newInsert(table, columns)
	if err != nil {
		return 0, err
	}
	if _, err := tx.ExecContext(ctx, tableSavepoint); err != nil {
		return 0, withoutValues(err)
	}
	written, stored := 0, 0
	for rows, err := range batches {
		if err != nil {
			return 0, err
		}
		counted, failed := statement.write(ctx, tx, rows, written)
		if failed != nil {
			return 0, statement.locate(ctx, tx, batches, failed)
		}
		written += len(rows)
		stored += counted
	}
	if _, err = tx.ExecContext(ctx, tableRelease); err != nil {
		return 0, withoutValues(err)
	}
	return stored, nil
}

// write writes rows, the first of which is the table's row offset, in
// statements of at most statementRows rows each, and returns how many the
// server counted as stored. It reports the statement the server refused as a
// [dataset.RowError] naming the rows it carried, with the transaction left
// failed.
func (s insert) write(ctx context.Context, tx *sql.Tx, rows [][]sql.NullString, offset int) (int, *dataset.RowError) {
	size := s.statementRows()
	stored := 0
	for start := 0; start < len(rows); start += size {
		end := min(start+size, len(rows))
		query, args := s.of(rows[start:end])
		counted, err := storedRows(tx.ExecContext(ctx, query, args...))
		if err != nil {
			failure := withoutValues(err)
			return 0, &dataset.RowError{
				First: offset + start, Last: offset + end - 1, Statement: !valueFailure(failure), Err: failure,
			}
		}
		// A rule can write several rows elsewhere for each row of the statement,
		// and the server then counts those.
		stored += min(int(counted), end-start)
	}
	return stored, nil
}

// storedRows returns the row count the server gave for a statement.
func storedRows(result sql.Result, err error) (int64, error) {
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

// statementRows is the most rows one INSERT statement carries: maxBatchRows,
// or fewer where that many rows would pass the parameter limit.
func (s insert) statementRows() int {
	return max(1, min(maxBatchRows, maxParameters/len(s.casts)))
}

// locate finds the row a statement failed on, which can depend on the rows
// written before it, as a trigger that reads the table does. It rolls the
// table back to its savepoint, writes the rows before the statement again,
// and halves the statement's rows. A failure no value caused, a pass that
// fails before it reaches the statement, or a statement that does not fail
// again is reported as the statement's rows. A prefix whose confirming run
// fails another way is searched again for that failure, which is reported in
// place of the first; when no row is named after such a search, the rows of
// the shorter prefix searched last are.
func (s insert) locate(ctx context.Context, tx *sql.Tx, batches iter.Seq2[[][]sql.NullString, error],
	failed *dataset.RowError,
) error {
	if failed.Statement {
		return failed
	}
	if _, err := tx.ExecContext(ctx, tableRollback); err != nil {
		return errors.Join(failed, withoutValues(err))
	}
	var carried [][]sql.NullString
	written := 0
	for rows, err := range batches {
		if err != nil {
			return errors.Join(failed, err)
		}
		before := min(len(rows), failed.First-written)
		if _, refused := s.write(ctx, tx, rows[:before], written); refused != nil {
			return failed
		}
		if before < len(rows) {
			carried = slices.Clone(rows[before : before+failed.Last-failed.First+1])
			break
		}
		written += len(rows)
	}
	if len(carried) == 0 {
		return failed
	}
	return located(locate(ctx, tx, len(carried), failed.Err, func(k int) error {
		query, args := s.of(carried[:k])
		_, err := tx.ExecContext(ctx, query, args...)
		return err
	}), failed.First)
}

// insert is the shape of the INSERT statement for one table and its written
// columns: the statement's head, and the cast of each column's text.
type insert struct {
	head  string
	casts []string
}

func newInsert(table dataset.Table, columns []string) (insert, error) {
	casts := make([]string, len(columns))
	names := make([]string, len(columns))
	overriding := ""
	for i, name := range columns {
		names[i] = quoteIdent(name)
		index := slices.IndexFunc(table.Columns, func(column dataset.Column) bool { return column.Name == name })
		if index < 0 {
			return insert{}, fmt.Errorf("table %s has no column %s", table.Name, name)
		}
		column := table.Columns[index]
		casts[i] = "AS " + column.CastType + ")"
		if column.GeneratedAlways {
			overriding = " OVERRIDING SYSTEM VALUE"
		}
	}
	head := "INSERT INTO " + table.Name + " (" + strings.Join(names, ", ") + ")" + overriding + " VALUES "
	return insert{head: head, casts: casts}, nil
}

// of returns the statement that writes rows, with one parameter per value.
func (s insert) of(rows [][]sql.NullString) (string, []any) {
	var statement strings.Builder
	statement.WriteString(s.head)
	args := make([]any, 0, len(rows)*len(s.casts))
	for i, row := range rows {
		if i > 0 {
			statement.WriteString(", ")
		}
		statement.WriteString("(")
		for j, value := range row {
			if j > 0 {
				statement.WriteString(", ")
			}
			args = append(args, value)
			statement.WriteString("CAST($" + strconv.Itoa(len(args)) + "::text " + s.casts[j])
		}
		statement.WriteString(")")
	}
	return statement.String(), args
}

// advanceQuery moves one sequence, named by the first parameter, past the
// largest value of one column, or below its smallest for a descending
// sequence. The sequence's own position is its last value, or one step
// before its start when nothing has drawn from it, and a sequence already
// past the column stays. The column and the table are spliced in where the
// query reads them, quoted.
func advanceQuery(column, table string) string {
	return strings.Join([]string{`SELECT setval(q.seq, q.target) FROM (
	SELECT s.seqrelid AS seq, s.seqincrement AS step,
		CAST(CASE WHEN s.seqincrement > 0 THEN (SELECT max(`, column, `) FROM `, table, `)
			ELSE (SELECT min(`, column, `) FROM `, table, `) END AS bigint) AS target,
		COALESCE(pg_sequence_last_value(s.seqrelid), s.seqstart - s.seqincrement) AS position
	FROM pg_sequence s
	WHERE s.seqrelid = to_regclass($1)
) q
WHERE q.step > 0 AND q.target > q.position OR q.step < 0 AND q.target < q.position`}, "")
}

// Advance implements dataset.Engine. Only an integer column is advanced: its
// largest value is the position a sequence that numbers it must pass.
func (Engine) Advance(ctx context.Context, tx *sql.Tx, table dataset.Table, columns []string) error {
	for _, column := range table.Columns {
		if column.Kind != dataset.KindInteger || !slices.Contains(columns, column.Name) {
			continue
		}
		for _, sequence := range column.Sequences {
			// The table is quoted by the catalog that described it and the
			// column by quoteIdent; the sequence name is a parameter.
			if _, err := tx.ExecContext(ctx, advanceQuery(quoteIdent(column.Name), table.Name), sequence.Name); err != nil {
				return fmt.Errorf("column %s, sequence %s: %w", column.Name, sequence.Name, withoutValues(err))
			}
		}
	}
	return nil
}

// Values implements dataset.Engine. A column whose type has a collation is
// ordered by the bytes of its text, under the C collation; any other by its
// value, so integers come in numeric order and dates in time order. Either
// way the order, and the parent a zipf reference favors, does not depend on
// the server's locale.
func (Engine) Values(ctx context.Context, tx *sql.Tx, table, column string, limit int) ([]string, error) {
	var collatable bool
	if err := tx.QueryRowContext(ctx, `SELECT a.attcollation <> 0 FROM pg_attribute a
		WHERE a.attrelid = to_regclass($1) AND a.attname = $2 AND NOT a.attisdropped`, table, column).Scan(&collatable); err != nil {
		return nil, fmt.Errorf("find column %s of %s: %w", column, table, withoutValues(err))
	}
	// Both names are quoted: the table by the catalog that described it, the
	// column by quoteIdent. Only the limit is a value, and it is a parameter.
	// The column is qualified wherever the query orders by it: a bare name in
	// ORDER BY names the output column first, which is the column's text.
	quoted := "t." + quoteIdent(column)
	order := quoted
	if collatable {
		order = quoted + ` COLLATE "C"`
	}
	query := strings.Join([]string{
		"SELECT CAST(", quoted, " AS text) FROM ", table, " AS t WHERE ", quoted, " IS NOT NULL ORDER BY ", order,
		", CAST(", quoted, ` AS text) COLLATE "C" LIMIT $1`,
	}, "")
	rows, err := tx.QueryContext(ctx, query, limit)
	if err != nil {
		return nil, withoutValues(err)
	}
	defer rows.Close()
	var values []string
	for rows.Next() {
		var value string
		if err := rows.Scan(&value); err != nil {
			return nil, withoutValues(err)
		}
		values = append(values, value)
	}
	return values, withoutValues(rows.Err())
}

func quoteIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}
