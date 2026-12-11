// Package pgdataset is the PostgreSQL engine of the dataset loader in
// migration/internal/dataset: it reads a table's columns, unique indexes and
// foreign keys from the catalog, compares and checks values the way the
// server does, writes rows with parameterized multi-row INSERT statements,
// advances the sequences behind the written columns, and reads a parent
// column for a generated reference.
//
// Every statement runs in the transaction the loader holds. A value is bound
// as text and cast to the column's base type by its catalog name, which
// carries no length, precision or scale, and the column then applies its own
// as an insert applies it. An explicit cast to character(n), bit(n) or their
// arrays would cut a value to fit; an insert refuses it instead. A numeric or
// time column rounds on insert too, so the loader asks [Engine.Changes] about
// every column with a length, precision or scale and refuses a value the
// column would change.
//
// No error this package returns carries the server's message, which quotes
// the value it could not take. A server error is reported by its SQLSTATE and
// the table, column, constraint and type it names.
package pgdataset

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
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

// withoutValues returns err with every server message removed. An error that
// did not come from the server, such as a closed connection or a canceled
// context, carries no value and is returned as it is.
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
		return dataset.Table{}, dataset.Refusef("table %s does not exist", name)
	}
	if err != nil {
		return dataset.Table{}, fmt.Errorf("find table %s: %w", name, withoutValues(err))
	}
	if table.Columns, err = columns(ctx, tx, oid); err != nil {
		return dataset.Table{}, fmt.Errorf("read the columns of %s: %w", table.Name, withoutValues(err))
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
const columnsQuery = `SELECT a.attname, format_type(a.atttypid, a.atttypmod),
		quote_ident(cn.nspname) || '.' || quote_ident(ct.typname),
		CASE WHEN s.element THEN '' ELSE bt.typname END,
		COALESCE(b.typmod, -1),
		COALESCE(quote_ident(lnsp.nspname) || '.' || quote_ident(l.collname), ''),
		NOT COALESCE(l.collisdeterministic, true),
		a.attnotnull, a.atthasdef OR a.attidentity <> '',
		a.attidentity <> '' OR COALESCE(pg_get_expr(d.adbin, d.adrelid) LIKE 'nextval(%', false),
		a.attidentity = 'a',
		a.attgenerated <> ''
	FROM pg_attribute a
	JOIN pg_type t ON t.oid = a.atttypid
	CROSS JOIN LATERAL (SELECT t.typcategory = 'A' AND t.typelem <> 0 AS element) s
	CROSS JOIN LATERAL (
		WITH RECURSIVE chain(oid, typmod, depth) AS (
			SELECT CASE WHEN s.element THEN t.typelem ELSE t.oid END, a.atttypmod, 0
			UNION ALL
			SELECT ty.typbasetype, ty.typtypmod, chain.depth + 1
			FROM chain JOIN pg_type ty ON ty.oid = chain.oid
			WHERE ty.typtype = 'd'
		)
		SELECT (array_agg(chain.oid ORDER BY chain.depth DESC))[1] AS base,
			(array_agg(chain.typmod ORDER BY chain.depth) FILTER (WHERE chain.typmod >= 0))[1] AS typmod
		FROM chain
	) b
	JOIN pg_type bt ON bt.oid = b.base
	JOIN pg_type ct ON ct.oid = CASE WHEN s.element AND bt.typarray <> 0 THEN bt.typarray
		WHEN s.element THEN t.oid ELSE bt.oid END
	JOIN pg_namespace cn ON cn.oid = ct.typnamespace
	LEFT JOIN pg_collation l ON l.oid = a.attcollation
	LEFT JOIN pg_namespace lnsp ON lnsp.oid = l.collnamespace
	LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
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
		var baseName string
		var typmod int
		if err := rows.Scan(&column.Name, &column.Type, &column.CastType, &baseName, &typmod, &column.Collation,
			&column.Nondeterministic, &column.NotNull, &column.HasDefault, &column.UniqueDefault,
			&column.GeneratedAlways, &column.Computed); err != nil {
			return nil, err
		}
		column.Kind = kinds[baseName]
		column.Bounded = typmod >= 0
		column.BlankPadded = baseName == "bpchar"
		switch {
		case (baseName == "varchar" || baseName == "bpchar") && typmod > varHeader:
			column.MaxLength = typmod - varHeader
		case baseName == "numeric" && typmod >= varHeader:
			column.Scale = numericScale(typmod)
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

func keys(ctx context.Context, tx *sql.Tx, oid int64) ([]dataset.Key, error) {
	rows, err := tx.QueryContext(ctx, `SELECT i.indexrelid, ic.relname, i.indisprimary,
			i.indexprs IS NOT NULL OR i.indpred IS NOT NULL, COALESCE(a.attname, '')
		FROM pg_index i
		JOIN pg_class ic ON ic.oid = i.indexrelid
		CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)
		LEFT JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
		WHERE i.indrelid = $1 AND i.indisunique AND k.ord <= i.indnkeyatts
		ORDER BY ic.relname, k.ord`, oid)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []dataset.Key
	var previous int64 = -1
	for rows.Next() {
		var index int64
		var key dataset.Key
		var column string
		if err := rows.Scan(&index, &key.Name, &key.Primary, &key.Conditional, &column); err != nil {
			return nil, err
		}
		if index != previous {
			result = append(result, key)
			previous = index
		}
		if column != "" {
			last := &result[len(result)-1]
			last.Columns = append(last.Columns, column)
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
	arrays := make([]any, len(columns))
	names := make([]string, len(columns))
	parameters := make([]string, len(columns))
	orders := make([]string, len(columns))
	for i, column := range columns {
		values := make([]string, len(tuples))
		for j, tuple := range tuples {
			values[j] = tuple[i]
		}
		arrays[i] = values
		names[i] = "c" + strconv.Itoa(i)
		parameters[i] = "$" + strconv.Itoa(i+1) + "::text[]"
		orders[i] = typed(names[i], column)
	}
	query := strings.Join([]string{
		"SELECT dense_rank() OVER (ORDER BY ", strings.Join(orders, ", "), ") FROM unnest(",
		strings.Join(parameters, ", "), ") WITH ORDINALITY AS v(", strings.Join(names, ", "), ", i) ORDER BY i",
	}, "")
	rows, err := tx.QueryContext(ctx, query, arrays...)
	if err != nil {
		return nil, withoutValues(err)
	}
	defer rows.Close()
	classes := make([]int64, 0, len(tuples))
	for rows.Next() {
		var class int64
		if err := rows.Scan(&class); err != nil {
			return nil, withoutValues(err)
		}
		classes = append(classes, class)
	}
	return classes, withoutValues(rows.Err())
}

// Changes implements dataset.Engine. A value changes when the column's
// type, applied with its length, precision or scale, gives a value its
// equality holds different from the value parsed without them. Padding a
// character value to its length is no change, because character comparison
// ignores trailing spaces; padding a bit string is one.
func (Engine) Changes(ctx context.Context, tx *sql.Tx, column dataset.Column, values []string) ([]int, error) {
	if len(values) == 0 {
		return nil, nil
	}
	parsed := "CAST(v.value AS " + column.CastType + ")"
	query := strings.Join([]string{
		"SELECT v.i FROM unnest($1::text[]) WITH ORDINALITY AS v(value, i) WHERE ",
		parsed, " IS DISTINCT FROM CAST(", parsed, " AS ", column.Type, ") ORDER BY v.i",
	}, "")
	rows, err := tx.QueryContext(ctx, query, values)
	if err != nil {
		return nil, withoutValues(err)
	}
	defer rows.Close()
	var changed []int
	for rows.Next() {
		var ordinal int
		if err := rows.Scan(&ordinal); err != nil {
			return nil, withoutValues(err)
		}
		changed = append(changed, ordinal-1)
	}
	return changed, withoutValues(rows.Err())
}

// Insert implements dataset.Engine.
func (Engine) Insert(ctx context.Context, tx *sql.Tx, table dataset.Table, columns []string, rows [][]sql.NullString) error {
	if len(rows) == 0 {
		return nil
	}
	casts := make([]string, len(columns))
	names := make([]string, len(columns))
	for i, name := range columns {
		names[i] = quoteIdent(name)
		casts[i] = "AS " + castType(table, name) + ")"
	}
	head := "INSERT INTO " + table.Name + " (" + strings.Join(names, ", ") + ") VALUES "
	batch := max(1, min(maxBatchRows, maxParameters/len(columns)))
	for start := 0; start < len(rows); start += batch {
		end := min(start+batch, len(rows))
		var statement strings.Builder
		statement.WriteString(head)
		args := make([]any, 0, (end-start)*len(columns))
		for i, row := range rows[start:end] {
			if i > 0 {
				statement.WriteString(", ")
			}
			statement.WriteString("(")
			for j, value := range row {
				if j > 0 {
					statement.WriteString(", ")
				}
				args = append(args, value)
				statement.WriteString("CAST($" + strconv.Itoa(len(args)) + "::text " + casts[j])
			}
			statement.WriteString(")")
		}
		if _, err := tx.ExecContext(ctx, statement.String(), args...); err != nil {
			return &dataset.RowError{First: start, Last: end - 1, Err: withoutValues(err)}
		}
	}
	return nil
}

func castType(table dataset.Table, name string) string {
	for _, column := range table.Columns {
		if column.Name == name {
			return column.CastType
		}
	}
	return "text"
}

// advanceQuery moves the sequence behind one column, found by
// pg_get_serial_sequence, which knows identity columns and serial columns
// alike, past the column's largest value, or below its smallest for a
// descending sequence. The sequence's own position is its last value, or one
// step before its start when nothing has drawn from it. The column and the
// table are spliced in where the query reads them, quoted.
func advanceQuery(column, table string) string {
	return strings.Join([]string{`SELECT setval(q.seq, q.target) FROM (
	SELECT s.seqrelid AS seq, s.seqincrement AS step,
		CAST(CASE WHEN s.seqincrement > 0 THEN (SELECT max(`, column, `) FROM `, table, `)
			ELSE (SELECT min(`, column, `) FROM `, table, `) END AS bigint) AS target,
		COALESCE(pg_sequence_last_value(s.seqrelid), s.seqstart - s.seqincrement) AS position
	FROM pg_sequence s
	WHERE s.seqrelid = to_regclass(pg_get_serial_sequence($1, $2))
) q
WHERE q.step > 0 AND q.target > q.position OR q.step < 0 AND q.target < q.position`}, "")
}

// Advance implements dataset.Engine. Only an integer column can be numbered
// by a sequence the server reports.
func (Engine) Advance(ctx context.Context, tx *sql.Tx, table dataset.Table, columns []string) error {
	for _, column := range table.Columns {
		if column.Kind != dataset.KindInteger || !slices.Contains(columns, column.Name) {
			continue
		}
		// The table is quoted by the catalog that described it and the
		// column by quoteIdent; the two names are also the parameters
		// pg_get_serial_sequence reads.
		if _, err := tx.ExecContext(ctx, advanceQuery(quoteIdent(column.Name), table.Name), table.Name, column.Name); err != nil {
			return fmt.Errorf("column %s: %w", column.Name, withoutValues(err))
		}
	}
	return nil
}

// Values implements dataset.Engine. The values are ordered by the bytes of
// their text, under the C collation, so the order, and the parent a zipf
// reference favors, does not depend on the column's collation or the
// server's locale.
func (Engine) Values(ctx context.Context, tx *sql.Tx, table, column string, limit int) ([]string, error) {
	// Both names are quoted: the table by the catalog that described it, the
	// column by quoteIdent. Only the limit is a value, and it is a parameter.
	quoted := quoteIdent(column)
	query := strings.Join([]string{
		"SELECT CAST(", quoted, " AS text) FROM ", table, " WHERE ", quoted, " IS NOT NULL ORDER BY CAST(",
		quoted, ` AS text) COLLATE "C" LIMIT $1`,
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
