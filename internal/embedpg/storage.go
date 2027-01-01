package embedpg

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"ptah.run/internal/embedbackend"
	"ptah.run/internal/embedgen"
	"ptah.run/internal/embedstore"
)

// generationStorage is what a retirement finds of a generation's storage.
type generationStorage struct {
	// rows is how many vectors the recorded columns hold.
	rows int
	// gone is whether the recorded columns are gone and nothing else in the
	// database holds the generation.
	gone bool
	// notes are what a reader of the plan has to know about the search for the
	// storage, such as a table Ptah could not read.
	notes []string
}

// CountGenerationRows counts the vectors a generation holds.
//
// A generation whose storage is gone holds none. A relation or its vector
// columns can be dropped outside Ptah, and a retirement still has to end such a
// generation: the registry and the change capture on the source outlive the
// storage. Storage under another name is not gone, and a count that answered
// none for it would let the registry record an end that did not happen, so it
// is an error that names where the storage is.
func CountGenerationRows(
	ctx context.Context, db *sql.DB, generation embedstore.Generation,
) (embedbackend.GenerationRows, error) {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return embedbackend.GenerationRows{}, fmt.Errorf("count the rows of generation %s: %w", generation.Identity, err)
	}
	defer func() { _ = tx.Rollback() }()
	storage, err := readGenerationStorage(ctx, tx, generation)
	if err != nil {
		return embedbackend.GenerationRows{}, err
	}
	return embedbackend.GenerationRows{Count: storage.rows, Notes: storage.notes}, nil
}

func readGenerationStorage(
	ctx context.Context, tx *sql.Tx, generation embedstore.Generation,
) (generationStorage, error) {
	const columns = `SELECT COALESCE(bool_or(attname = $2), false), COALESCE(bool_or(attname = $3), false)
		FROM pg_catalog.pg_attribute WHERE attrelid = to_regclass($1) AND NOT attisdropped`
	table := qualify(generation.TargetSchema, generation.TargetTable)
	var vectors, identities bool
	if err := tx.QueryRowContext(ctx, columns, table, generation.TargetColumn, generation.TargetColumn+GenerationSuffix).
		Scan(&vectors, &identities); err != nil {
		return generationStorage{}, fmt.Errorf("read the columns of generation %s: %w", generation.Identity, err)
	}
	if !vectors {
		if err := refuseCommentedElsewhere(ctx, tx, generation); err != nil {
			return generationStorage{}, err
		}
	}
	if !vectors && !identities {
		notes, err := refuseRowsElsewhere(ctx, tx, generation)
		if err != nil {
			return generationStorage{}, err
		}
		return generationStorage{gone: true, notes: notes}, nil
	}
	// One of the two columns left behind is storage nobody can count when it is
	// the vector column, and the statement then fails and names the other one.
	// #nosec G201 -- relation and column names from the registry, through
	// qualify and quoteIdentifier.
	count := fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE %s = $1", table, quoteIdentifier(generation.TargetColumn+GenerationSuffix))
	var storage generationStorage
	if err := tx.QueryRowContext(ctx, count, generation.Identity).Scan(&storage.rows); err != nil {
		return generationStorage{}, fmt.Errorf("count the rows of generation %s: %w", generation.Identity, err)
	}
	return storage, nil
}

// refuseCommentedElsewhere refuses a generation whose vector column is not where
// the registry says while a comment Ptah wrote names it somewhere else. A
// relation Ptah created for a generation says so in its comment and a vector
// column in its own, and both comments stay when the object is renamed or moved
// to another schema. The relation is found too when the registry recorded no
// schema and the search_path of this connection does not reach it.
func refuseCommentedElsewhere(ctx context.Context, db queryRower, generation embedstore.Generation) error {
	const query = `SELECT c.oid::regclass::text, COALESCE(quote_ident(a.attname), '')
		FROM pg_catalog.pg_description d
		JOIN pg_catalog.pg_class c ON c.oid = d.objoid AND c.relkind IN ('r', 'p')
		LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum = d.objsubid AND d.objsubid > 0
		WHERE d.classoid = 'pg_catalog.pg_class'::regclass
			AND (d.objsubid = 0 AND d.description = $2 AND c.oid IS DISTINCT FROM to_regclass($1)
				OR d.objsubid > 0 AND starts_with(d.description, $3))
		ORDER BY d.objsubid, 1 LIMIT 1`
	recorded := qualify(generation.TargetSchema, generation.TargetTable)
	var table, column string
	err := db.QueryRowContext(ctx, query, recorded, embedgen.TableComment(generation.Identity),
		embedgen.ColumnCommentStart(generation.Identity)).Scan(&table, &column)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return nil
	case err != nil:
		return fmt.Errorf("read the comments of generation %s: %w", generation.Identity, err)
	case column == "":
		return fmt.Errorf("%w: generation %s is recorded in %s, and the table Ptah created for it is %s; "+
			"give the table its recorded name and schema back, or connect with a search_path that reaches it",
			embedstore.ErrConflict, generation.Identity, recorded, table)
	default:
		return fmt.Errorf("%w: generation %s is recorded in %s, and the column Ptah created for its vectors is %s.%s; %s",
			embedstore.ErrConflict, generation.Identity, recordedColumn(generation), table, column, columnRemedy)
	}
}

// columnRemedy is how storage found under another name becomes a generation a
// retirement can end.
const columnRemedy = "give the table and its columns their recorded names and schema back, " +
	"or connect with a search_path that reaches the table"

func recordedColumn(generation embedstore.Generation) string {
	return qualify(generation.TargetSchema, generation.TargetTable) + "." + quoteIdentifier(generation.TargetColumn)
}

// vectorTable is a table whose vector column may be a generation's under another
// name.
type vectorTable struct {
	// name is the table, as a statement of this connection spells it.
	name string
	// search is the statement that answers which text column of the table names a
	// generation in some row. It is "" when this role can read no such column.
	search string
	// whole is whether this role reads every row of every text column.
	whole bool
}

// refuseRowsElsewhere refuses a generation neither of whose recorded columns is
// there while another column names it in its rows. Every row Ptah writes names
// its generation, so this finds storage whose comments are gone, as after a
// restore without them.
//
// A table this role cannot read is somebody else's as a rule, and the operator
// may have no way to change that. So it does not stop the retirement, and the
// note names it.
func refuseRowsElsewhere(ctx context.Context, tx *sql.Tx, generation embedstore.Generation) (notes []string, err error) {
	tables, err := vectorTables(ctx, tx, generation)
	if err != nil {
		return nil, err
	}
	var unread []string
	for _, table := range tables {
		column, err := namingColumn(ctx, tx, table, generation)
		if err != nil {
			return nil, err
		}
		if column != "" {
			return nil, fmt.Errorf("%w: generation %s is recorded in %s, which is not there, and rows of %s name it in column %s; %s",
				embedstore.ErrConflict, generation.Identity, recordedColumn(generation), table.name, column, columnRemedy)
		}
		if !table.whole {
			unread = append(unread, table.name)
		}
	}
	if len(unread) > 0 {
		notes = append(notes, "this role cannot read every row of "+strings.Join(unread, ", ")+
			", so Ptah does not know whether vectors of the generation are there")
	}
	return notes, nil
}

// vectorTables lists the tables with a vector column that can be the
// generation's. Every role can read comments, and the ones Ptah writes say which
// generation a table or a vector column is for, so what names another generation
// is left out. A partition and a child table repeat their parent's columns, and
// the parent answers for them.
func vectorTables(ctx context.Context, tx *sql.Tx, generation embedstore.Generation) ([]vectorTable, error) {
	const query = `SELECT c.oid::regclass::text,
			CASE WHEN has_schema_privilege(c.relnamespace, 'USAGE') AND texts.names IS NOT NULL THEN format(
				'SELECT CASE $1::text %s END FROM %s WHERE $1::text IN (%s) LIMIT 1', texts.cases, c.oid::regclass, texts.names) ELSE '' END,
			has_schema_privilege(c.relnamespace, 'USAGE') AND texts.whole AND NOT row_security_active(c.oid)
		FROM pg_catalog.pg_class c CROSS JOIN LATERAL (
			SELECT string_agg(quote_ident(attname), ', ') FILTER (WHERE readable) AS names,
				string_agg(format('WHEN %I THEN %L', attname, quote_ident(attname)), ' ') FILTER (WHERE readable) AS cases,
				COALESCE(bool_and(readable), true) AS whole
			FROM (SELECT attname, has_column_privilege(attrelid, attnum, 'SELECT') AS readable FROM pg_catalog.pg_attribute
				WHERE attrelid = c.oid AND attnum > 0 AND NOT attisdropped AND atttypid = 'pg_catalog.text'::regtype) a) texts
		WHERE c.relkind IN ('r', 'p') AND c.relpersistence <> 't'
			AND (obj_description(c.oid, 'pg_class') = $1 OR NOT starts_with(COALESCE(obj_description(c.oid, 'pg_class'), ''), $2))
			AND EXISTS (SELECT 1 FROM pg_catalog.pg_attribute v JOIN pg_catalog.pg_type t ON t.oid = v.atttypid
				WHERE v.attrelid = c.oid AND NOT v.attisdropped AND v.attinhcount = 0 AND t.typname IN ('vector', 'halfvec', 'sparsevec')
					AND (starts_with(col_description(c.oid, v.attnum), $3)
						OR NOT starts_with(COALESCE(col_description(c.oid, v.attnum), ''), $4)))
		ORDER BY 1`
	rows, err := tx.QueryContext(ctx, query, embedgen.TableComment(generation.Identity), embedgen.TableComment(""),
		embedgen.ColumnCommentStart(generation.Identity), embedgen.ColumnCommentPrefix)
	if err != nil {
		return nil, fmt.Errorf("list the tables that hold vectors: %w", err)
	}
	defer rows.Close()
	var tables []vectorTable
	for rows.Next() {
		var table vectorTable
		if err := rows.Scan(&table.name, &table.search, &table.whole); err != nil {
			return nil, fmt.Errorf("list the tables that hold vectors: %w", err)
		}
		tables = append(tables, table)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list the tables that hold vectors: %w", err)
	}
	return tables, nil
}

// namingColumn is the text column of table whose rows name the generation, and
// "" when no row this role reads does.
func namingColumn(ctx context.Context, tx *sql.Tx, table vectorTable, generation embedstore.Generation) (string, error) {
	if table.search == "" {
		return "", nil
	}
	var column string
	err := tx.QueryRowContext(ctx, table.search, generation.Identity).Scan(&column)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return "", fmt.Errorf("look for generation %s in %s: %w", generation.Identity, table.name, err)
	}
	return column, nil
}
