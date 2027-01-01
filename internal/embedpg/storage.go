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

// CountGenerationRows counts the vectors a generation holds, for the plan of its
// retirement.
//
// A generation whose storage is gone holds none. A relation or its vector
// columns can be dropped outside Ptah, and a retirement still has to end such a
// generation: the registry and the change capture on the source outlive the
// storage. Storage under another name is not gone, and a count that answered
// none for it would let the registry record an end that did not happen, so it
// is an error that names where the storage is.
//
// The search for that storage can read large tables and wait for a foreign
// server. It happens here and not in the retirement, which locks the source
// against every writer.
func CountGenerationRows(
	ctx context.Context, db *sql.DB, generation embedstore.Generation,
) (embedbackend.GenerationRows, error) {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return embedbackend.GenerationRows{}, fmt.Errorf("count the rows of generation %s: %w", generation.Identity, err)
	}
	defer func() { _ = tx.Rollback() }()
	missing, err := missingColumns(ctx, tx, generation)
	if err != nil {
		return embedbackend.GenerationRows{}, err
	}
	rows := embedbackend.GenerationRows{Missing: missing}
	if missing.Vectors {
		if err := refuseMovedTable(ctx, tx, generation); err != nil {
			return embedbackend.GenerationRows{}, err
		}
		if rows.Notes, err = refuseRowsElsewhere(ctx, tx, generation, !missing.Generations); err != nil {
			return embedbackend.GenerationRows{}, err
		}
	}
	if rows.Count, err = recordedRows(ctx, tx, generation, missing); err != nil {
		return embedbackend.GenerationRows{}, err
	}
	return rows, nil
}

// missingColumns asks the catalog which recorded columns of a generation are not
// there, in a relation that may be gone itself.
func missingColumns(
	ctx context.Context, tx *sql.Tx, generation embedstore.Generation,
) (embedbackend.MissingColumns, error) {
	const query = `SELECT NOT COALESCE(bool_or(attname = $2), false), NOT COALESCE(bool_or(attname = $3), false)
		FROM pg_catalog.pg_attribute WHERE attrelid = to_regclass($1) AND NOT attisdropped`
	var missing embedbackend.MissingColumns
	if err := tx.QueryRowContext(ctx, query, qualify(generation.TargetSchema, generation.TargetTable),
		generation.TargetColumn, generation.TargetColumn+GenerationSuffix).Scan(&missing.Vectors, &missing.Generations); err != nil {
		return embedbackend.MissingColumns{}, fmt.Errorf("read the columns of generation %s: %w", generation.Identity, err)
	}
	return missing, nil
}

// columnsNamed names the recorded columns that missing says are not there.
func columnsNamed(generation embedstore.Generation, missing embedbackend.MissingColumns) string {
	vectors, generations := generation.TargetColumn, generation.TargetColumn+GenerationSuffix
	switch {
	case missing.Both():
		return "the columns " + vectors + " and " + generations + " are"
	case missing.Vectors:
		return "the column " + vectors + " is"
	case missing.Generations:
		return "the column " + generations + " is"
	default:
		return "no column is"
	}
}

// recordedRows counts the rows that name the generation in its recorded column,
// and answers none where nothing of its storage is left. A vector column without
// that column is storage nobody can count, and the statement then fails and
// names the missing one.
func recordedRows(
	ctx context.Context, tx *sql.Tx, generation embedstore.Generation, missing embedbackend.MissingColumns,
) (int, error) {
	if missing.Both() {
		return 0, nil
	}
	// #nosec G201 -- relation and column names from the registry, through
	// qualify and quoteIdentifier.
	query := fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE %s = $1",
		qualify(generation.TargetSchema, generation.TargetTable), quoteIdentifier(generation.TargetColumn+GenerationSuffix))
	var count int
	if err := tx.QueryRowContext(ctx, query, generation.Identity).Scan(&count); err != nil {
		return 0, fmt.Errorf("count the rows of generation %s: %w", generation.Identity, err)
	}
	return count, nil
}

// refuseMovedTable refuses a generation whose vector column is not where the
// registry says while the relation Ptah created for it is somewhere else. Such a
// relation says whose it is in its comment, which stays through a rename and a
// move to another schema, and which no copy of the table takes along. The
// relation is found too when the registry recorded no schema and the search_path
// of this connection does not reach it.
func refuseMovedTable(ctx context.Context, tx *sql.Tx, generation embedstore.Generation) error {
	const query = `SELECT c.oid::regclass::text
		FROM pg_catalog.pg_description d
		JOIN pg_catalog.pg_class c ON c.oid = d.objoid AND c.relkind IN ('r', 'p')
		WHERE d.classoid = 'pg_catalog.pg_class'::regclass AND d.objsubid = 0 AND d.description = $2
			AND c.oid IS DISTINCT FROM to_regclass($1)
		ORDER BY 1 LIMIT 1`
	recorded := qualify(generation.TargetSchema, generation.TargetTable)
	var table string
	err := tx.QueryRowContext(ctx, query, recorded, embedgen.TableComment(generation.Identity)).Scan(&table)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read the table comments of generation %s: %w", generation.Identity, err)
	}
	return fmt.Errorf("%w: generation %s is recorded in %s, and the table Ptah created for it is %s; "+
		"give the table its recorded name and schema back, or connect with a search_path that reaches it",
		embedstore.ErrConflict, generation.Identity, recorded, table)
}

// vectorTable is a table whose vector column may be a generation's under another
// name.
type vectorTable struct {
	// name is the table, as a statement of this connection spells it.
	name string
	// search is the statement that answers which string column of the table names a
	// generation in some row. It is "" when this role can read no such column.
	search string
	// commented is the column whose comment names the generation, and "" when the
	// table has none. Ptah writes that comment on the vector column.
	commented string
	// whole is whether this role reads every row of every string column.
	whole bool
}

// refuseRowsElsewhere refuses a generation whose recorded vector column is not
// there while rows beside another vector column name it. Every row Ptah writes
// names its generation, so this finds storage whose comments are gone, as after a
// restore without them.
//
// The comment of a vector column says where the storage went, until the rows
// there say otherwise: CREATE TABLE ... (LIKE ... INCLUDING ALL) copies it to a
// table that holds no vector. So a commented table is no storage once every row
// of it was read and none names the generation, and it is refused when its rows
// cannot be read. The comment also decides where to look with onlyCommented,
// which a caller sets when the recorded rows still name the generation: the
// vector column was dropped or renamed then, and only a comment tells a renamed
// one from a copy of the rows.
//
// Any other table this role cannot read is somebody else's as a rule, and the
// operator may have no way to change that. So it does not stop the retirement,
// and the note names it. The same holds for a table the server cannot finish
// reading.
func refuseRowsElsewhere(ctx context.Context, tx *sql.Tx, generation embedstore.Generation, onlyCommented bool) (notes []string, err error) {
	tables, err := vectorTables(ctx, tx, generation, onlyCommented)
	if err != nil {
		return nil, err
	}
	var unread []string
	for _, table := range tables {
		column, failure, err := namingColumn(ctx, tx, table, generation)
		if err != nil {
			return nil, err
		}
		if column != "" {
			return nil, table.holds(generation, column)
		}
		switch {
		case table.commented != "" && failure != nil:
			return nil, table.mayHold(generation, failure.Error())
		case table.commented != "" && !table.whole:
			return nil, table.mayHold(generation, "this role cannot read every row of the table")
		case failure != nil && readableLater(failure.SQLState()):
			return nil, table.unsearched(generation, failure)
		case failure != nil:
			notes = append(notes, fmt.Sprintf("Ptah could not finish reading %s, so it does not know whether vectors of the generation are there: %v",
				table.name, failure))
		case !table.whole:
			unread = append(unread, table.name)
		case table.commented != "":
			notes = append(notes, fmt.Sprintf("the comment of %s.%s names the generation and no row there does, so Ptah does not count the column as its storage",
				table.name, table.commented))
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
//
// Ptah writes the generation into a column of type text, and somebody can give
// it another string type later. So every column of the string category is read.
//
// A table with the comment of this generation on a column is always in the list.
// A generation can have its column in a table Ptah created for another one, and
// a table with that comment can have become a partition since.
func vectorTables(ctx context.Context, tx *sql.Tx, generation embedstore.Generation, onlyCommented bool) ([]vectorTable, error) {
	const query = `SELECT c.oid::regclass::text,
			CASE WHEN has_schema_privilege(c.relnamespace, 'USAGE') AND texts.names IS NOT NULL THEN format(
				'SELECT CASE $1::text %s END FROM %s WHERE $1::text IN (%s) LIMIT 1', texts.cases, c.oid::regclass, texts.names) ELSE '' END,
			COALESCE(vectors.commented, ''),
			has_schema_privilege(c.relnamespace, 'USAGE') AND texts.whole AND NOT row_security_active(c.oid)
		FROM pg_catalog.pg_class c CROSS JOIN LATERAL (
			SELECT string_agg(quote_ident(attname), ', ') FILTER (WHERE readable) AS names,
				string_agg(format('WHEN %I THEN %L', attname, quote_ident(attname)), ' ') FILTER (WHERE readable) AS cases,
				COALESCE(bool_and(readable), true) AS whole
			FROM (SELECT attname, has_column_privilege(attrelid, attnum, 'SELECT') AS readable
				FROM pg_catalog.pg_attribute JOIN pg_catalog.pg_type ON pg_type.oid = atttypid AND typcategory = 'S'
				WHERE attrelid = c.oid AND attnum > 0 AND NOT attisdropped) a) texts
		CROSS JOIN LATERAL (
			SELECT min(quote_ident(v.attname)) AS commented
			FROM pg_catalog.pg_description d JOIN pg_catalog.pg_attribute v ON v.attrelid = d.objoid AND v.attnum = d.objsubid
			WHERE d.objoid = c.oid AND d.classoid = 'pg_catalog.pg_class'::regclass AND d.objsubid > 0
				AND starts_with(d.description, $3)) vectors
		WHERE c.relkind IN ('r', 'p') AND c.relpersistence <> 't'
			AND (vectors.commented IS NOT NULL OR NOT $5
				AND (obj_description(c.oid, 'pg_class') = $1 OR NOT starts_with(COALESCE(obj_description(c.oid, 'pg_class'), ''), $2))
				AND EXISTS (SELECT 1 FROM pg_catalog.pg_attribute v JOIN pg_catalog.pg_type t ON t.oid = v.atttypid
					WHERE v.attrelid = c.oid AND NOT v.attisdropped AND v.attinhcount = 0 AND t.typname IN ('vector', 'halfvec', 'sparsevec')
						AND NOT starts_with(COALESCE(col_description(c.oid, v.attnum), ''), $4)))
		ORDER BY 1`
	rows, err := tx.QueryContext(ctx, query, embedgen.TableComment(generation.Identity), embedgen.TableComment(""),
		embedgen.ColumnCommentStart(generation.Identity), embedgen.ColumnCommentPrefix, onlyCommented)
	if err != nil {
		return nil, fmt.Errorf("list the tables that hold vectors: %w", err)
	}
	defer rows.Close()
	var tables []vectorTable
	for rows.Next() {
		var table vectorTable
		if err := rows.Scan(&table.name, &table.search, &table.commented, &table.whole); err != nil {
			return nil, fmt.Errorf("list the tables that hold vectors: %w", err)
		}
		tables = append(tables, table)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list the tables that hold vectors: %w", err)
	}
	return tables, nil
}

// recordedColumn is where the registry says the vectors of a generation are.
func recordedColumn(generation embedstore.Generation) string {
	return qualify(generation.TargetSchema, generation.TargetTable) + "." + quoteIdentifier(generation.TargetColumn)
}

// holds is the refusal of a generation whose rows column of the table names.
func (t vectorTable) holds(generation embedstore.Generation, column string) error {
	vectors := ""
	if t.commented != "" {
		vectors = " beside its vector column " + t.commented
	}
	return fmt.Errorf("%w: generation %s is recorded in %s, which is not there, and rows of %s name it in column %s%s; "+
		"give the table and its columns their recorded names and schema back, or connect with a search_path that reaches the table, "+
		"or drop that column of %s if the table is a copy you keep",
		embedstore.ErrConflict, generation.Identity, recordedColumn(generation), t.name, column, vectors, t.name)
}

// mayHold is the refusal of a generation that a comment in the table names while
// Ptah could not read whether its rows do.
func (t vectorTable) mayHold(generation embedstore.Generation, reason string) error {
	return fmt.Errorf("%w: generation %s is recorded in %s, which is not there, and the comment of %s.%s names the generation, "+
		"but Ptah could not read whether the rows there do (%s); "+
		"give the table and its columns their recorded names and schema back; if the table is a copy you keep, remove that comment, "+
		"or retire over a connection that can read every row of %s",
		embedstore.ErrConflict, generation.Identity, recordedColumn(generation), t.name, t.commented, reason, t.name)
}

// serverAnswer is an error the server sent, which leaves the connection usable.
type serverAnswer interface {
	error
	SQLState() string
}

// namingColumn is the string column of table whose rows name the generation, and
// "" when no row this role reads does.
//
// failure is what the server answered when it could not finish reading the
// table, as with a partition on a foreign server that is down. The read runs
// under a savepoint that is always rolled back: an error ends the work of the
// transaction otherwise, and a read keeps its lock on the table to the end of it.
func namingColumn(
	ctx context.Context, tx *sql.Tx, table vectorTable, generation embedstore.Generation,
) (column string, failure serverAnswer, err error) {
	if table.search == "" {
		return "", nil, nil
	}
	if _, err := tx.ExecContext(ctx, "SAVEPOINT "+searchSavepoint); err != nil {
		return "", nil, table.unsearched(generation, err)
	}
	err = tx.QueryRowContext(ctx, table.search, generation.Identity).Scan(&column)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	if errors.As(err, &failure) && ctx.Err() == nil {
		err = nil
	}
	if err == nil {
		_, err = tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+searchSavepoint+"; RELEASE SAVEPOINT "+searchSavepoint)
	}
	if err != nil {
		return "", nil, table.unsearched(generation, err)
	}
	return column, failure, nil
}

// unsearched is the error of a search that did not end.
func (t vectorTable) unsearched(generation embedstore.Generation, err error) error {
	return fmt.Errorf("look for generation %s in %s: %w", generation.Identity, t.name, err)
}

// searchSavepoint is the savepoint one table is searched under.
const searchSavepoint = "ptah_generation_search"

// readableLater reports whether the server gave up a read for a reason that
// passes, so that the same read can succeed a moment later. Class 40 is a
// transaction rolled back, such as a deadlock, and class 57 an operator who
// intervened: a statement timeout, a canceled query, a server that starts or
// stops. 55P03 is a lock that was not available in time. 42P01 and 42703 are a
// table and a column that somebody renamed or dropped after the search listed
// them, so the next search finds them under their new names.
func readableLater(state string) bool {
	return strings.HasPrefix(state, "40") || strings.HasPrefix(state, "57") ||
		state == "55P03" || state == "42P01" || state == "42703"
}
