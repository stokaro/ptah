// Package pgdataset is the PostgreSQL engine of the dataset loader in
// migration/internal/dataset: it reads a table's columns, unique indexes and
// foreign keys from the catalog, writes rows with parameterized multi-row
// INSERT statements, and reads a parent column for a generated reference.
//
// Every statement runs in the transaction the loader holds. A value is bound
// as text and cast to the column's type without its length or precision, so
// a value too long for a varchar(n) column fails the insert instead of being
// cut to fit.
package pgdataset

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"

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
// pg_type.typname. A domain or any other type has no kind.
var kinds = map[string]dataset.Kind{
	"int2": dataset.KindInteger, "int4": dataset.KindInteger, "int8": dataset.KindInteger,
	"numeric": dataset.KindNumeric, "float4": dataset.KindNumeric, "float8": dataset.KindNumeric,
	"text": dataset.KindText, "varchar": dataset.KindText, "bpchar": dataset.KindText,
	"bool":      dataset.KindBoolean,
	"date":      dataset.KindDate,
	"timestamp": dataset.KindTimestamp, "timestamptz": dataset.KindTimestamp,
	"uuid": dataset.KindUUID,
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
		return dataset.Table{}, fmt.Errorf("find table %s: %w", name, err)
	}
	if table.Columns, err = columns(ctx, tx, oid); err != nil {
		return dataset.Table{}, fmt.Errorf("read the columns of %s: %w", table.Name, err)
	}
	if table.Keys, err = keys(ctx, tx, oid); err != nil {
		return dataset.Table{}, fmt.Errorf("read the unique indexes of %s: %w", table.Name, err)
	}
	if table.ForeignKeys, err = foreignKeys(ctx, tx, oid); err != nil {
		return dataset.Table{}, fmt.Errorf("read the foreign keys of %s: %w", table.Name, err)
	}
	return table, nil
}

func columns(ctx context.Context, tx *sql.Tx, oid int64) ([]dataset.Column, error) {
	rows, err := tx.QueryContext(ctx, `SELECT a.attname, format_type(a.atttypid, NULL), t.typname,
			CASE WHEN t.typname IN ('varchar', 'bpchar') AND a.atttypmod > 4 THEN a.atttypmod - 4 ELSE 0 END,
			a.attnotnull, a.atthasdef OR a.attidentity <> '',
			a.attidentity <> '' OR COALESCE(pg_get_expr(d.adbin, d.adrelid) LIKE 'nextval(%', false),
			a.attgenerated <> ''
		FROM pg_attribute a
		JOIN pg_type t ON t.oid = a.atttypid
		LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
		WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped
		ORDER BY a.attnum`, oid)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []dataset.Column
	for rows.Next() {
		var column dataset.Column
		var typeName string
		if err := rows.Scan(&column.Name, &column.Type, &typeName, &column.MaxLength, &column.NotNull,
			&column.HasDefault, &column.UniqueDefault, &column.Computed); err != nil {
			return nil, err
		}
		column.Kind = kinds[typeName]
		result = append(result, column)
	}
	return result, rows.Err()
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

// Insert implements dataset.Engine.
func (Engine) Insert(ctx context.Context, tx *sql.Tx, table dataset.Table, columns []string, rows [][]sql.NullString) error {
	if len(rows) == 0 {
		return nil
	}
	casts := make([]string, len(columns))
	names := make([]string, len(columns))
	for i, name := range columns {
		names[i] = quoteIdent(name)
		casts[i] = "AS " + columnType(table, name) + ")"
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
			return err
		}
	}
	return nil
}

func columnType(table dataset.Table, name string) string {
	for _, column := range table.Columns {
		if column.Name == name {
			return column.Type
		}
	}
	return "text"
}

// Values implements dataset.Engine.
func (Engine) Values(ctx context.Context, tx *sql.Tx, table, column string, limit int) ([]string, error) {
	// Both names are quoted: the table by the catalog that described it, the
	// column by quoteIdent. Only the limit is a value, and it is a parameter.
	quoted := quoteIdent(column)
	query := strings.Join([]string{
		"SELECT CAST(", quoted, " AS text) FROM ", table, " WHERE ", quoted, " IS NOT NULL ORDER BY ", quoted, " LIMIT $1",
	}, "")
	rows, err := tx.QueryContext(ctx, query, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var values []string
	for rows.Next() {
		var value string
		if err := rows.Scan(&value); err != nil {
			return nil, err
		}
		values = append(values, value)
	}
	return values, rows.Err()
}

func quoteIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}
