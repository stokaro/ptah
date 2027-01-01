package embedpg

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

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
	ctx context.Context, db queryRower, generation embedstore.Generation,
) (int, error) {
	storage, err := readGenerationStorage(ctx, db, generation)
	return storage.rows, err
}

func readGenerationStorage(
	ctx context.Context, db queryRower, generation embedstore.Generation,
) (generationStorage, error) {
	const columns = `SELECT COALESCE(bool_or(attname = $2), false), COALESCE(bool_or(attname = $3), false)
		FROM pg_catalog.pg_attribute WHERE attrelid = to_regclass($1) AND NOT attisdropped`
	table := qualify(generation.TargetSchema, generation.TargetTable)
	var vectors, identities bool
	if err := db.QueryRowContext(ctx, columns, table, generation.TargetColumn, generation.TargetColumn+GenerationSuffix).
		Scan(&vectors, &identities); err != nil {
		return generationStorage{}, fmt.Errorf("read the columns of generation %s: %w", generation.Identity, err)
	}
	if !vectors {
		if err := refuseCommentedElsewhere(ctx, db, generation); err != nil {
			return generationStorage{}, err
		}
	}
	if !vectors && !identities {
		if err := refuseRowsElsewhere(ctx, db, generation); err != nil {
			return generationStorage{}, err
		}
		return generationStorage{gone: true}, nil
	}
	// One of the two columns left behind is storage nobody can count when it is
	// the vector column, and the statement then fails and names the other one.
	// #nosec G201 -- relation and column names from the registry, through
	// qualify and quoteIdentifier.
	count := fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE %s = $1", table, quoteIdentifier(generation.TargetColumn+GenerationSuffix))
	var storage generationStorage
	if err := db.QueryRowContext(ctx, count, generation.Identity).Scan(&storage.rows); err != nil {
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

// refuseRowsElsewhere refuses a generation neither of whose recorded columns is
// there while another column names it in its rows. Every row Ptah writes names
// its generation, so this finds storage whose comments are gone, as after a
// restore without them.
//
// It reads the text columns of each table that has a vector column. A table this
// role cannot read belongs to somebody else, unless it has a column of the
// recorded name: the read then fails and names the table. A partition and a
// child table repeat their parent's columns, and the parent answers for them.
func refuseRowsElsewhere(ctx context.Context, db queryRower, generation embedstore.Generation) error {
	const search = `SELECT COALESCE(string_agg(format(
				'SELECT %L AS found WHERE EXISTS (SELECT 1 FROM %s WHERE $1 IN (%s))', relation, relation, columns), ' UNION ALL '), '')
		FROM (SELECT c.oid::regclass::text AS relation, string_agg(quote_ident(a.attname), ', ' ORDER BY a.attnum) AS columns
			FROM pg_catalog.pg_class c
			JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
				AND a.atttypid = 'pg_catalog.text'::regtype AND a.attinhcount = 0
			WHERE c.relkind IN ('r', 'p') AND c.relpersistence <> 't'
				AND EXISTS (SELECT 1 FROM pg_catalog.pg_attribute v JOIN pg_catalog.pg_type t ON t.oid = v.atttypid
					WHERE v.attrelid = c.oid AND NOT v.attisdropped AND t.typname IN ('vector', 'halfvec', 'sparsevec'))
				AND (a.attname = $1 OR has_schema_privilege(c.relnamespace, 'USAGE') AND has_column_privilege(c.oid, a.attnum, 'SELECT'))
			GROUP BY c.oid) candidate`
	var statement string
	if err := db.QueryRowContext(ctx, search, generation.TargetColumn+GenerationSuffix).Scan(&statement); err != nil {
		return fmt.Errorf("list the tables that hold vectors: %w", err)
	}
	if statement == "" {
		return nil
	}
	var table sql.NullString
	// #nosec G202 -- the server composed the statement from its own catalog,
	// with its own quoting.
	if err := db.QueryRowContext(ctx, "SELECT min(found) FROM ("+statement+") holders", generation.Identity).Scan(&table); err != nil {
		return fmt.Errorf("look for the rows of generation %s: %w", generation.Identity, err)
	}
	if !table.Valid {
		return nil
	}
	return fmt.Errorf("%w: generation %s is recorded in %s, which is not there, and %s holds rows of it; %s",
		embedstore.ErrConflict, generation.Identity, recordedColumn(generation), table.String, columnRemedy)
}
