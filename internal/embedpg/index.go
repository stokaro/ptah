package embedpg

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"ptah.run/internal/embedbackend"
	"ptah.run/internal/embedgen"
)

// indexDatabase is the SQL surface index creation needs. Both *sql.DB and the
// dedicated *sql.Conn used by Store.EnsureRunIndex implement it; the latter is
// what keeps one PostgreSQL session-level lifecycle lock across CREATE INDEX
// CONCURRENTLY, which cannot run inside a transaction.
type indexDatabase interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// EnsureIndex builds the generation's vector index and leaves it valid.
//
// It exists because nothing built one. `ptah inference plan` has always listed
// `[index] build the vector index and wait for it to be valid` as a step,
// `Spec.TargetObjects` has always derived the index, and the only consumers
// read it -- to verify one, to drop one. A specification naming an index method
// described a generation that could never become ready: verification reported
// the index absent, and the rollback policy required one
// (stokaro/ptah#2415).
//
// After the backfill rather than in prepare. An IVFFlat index trains its lists
// on the data present when it is built, so one built over an empty column is
// valid and useless.
func EnsureIndex(ctx context.Context, db indexDatabase, spec embedgen.Spec) (embedbackend.IndexOutcome, error) {
	objects, err := spec.TargetObjects()
	if err != nil {
		return "", err
	}
	if !objects.HasIndex {
		return embedbackend.IndexNotDeclared, nil
	}
	name := objects.Index.Name

	// Present AND valid, because the two are different states and only one of
	// them is finished. A concurrent build that failed leaves an index behind
	// that PostgreSQL will not use, so asking only whether it EXISTS would
	// report a generation ready while every query over it is a sequential scan
	// over the whole corpus.
	state, err := indexState(ctx, db, spec.Target.Schema, spec.Target.Table, spec.Target.Column, name)
	if err != nil {
		return "", err
	}
	if state.wrongTarget {
		return "", fmt.Errorf("index %s belongs to a different table or column", name)
	}
	if state.valid {
		return embedbackend.IndexAlreadyValid, nil
	}
	outcome := embedbackend.IndexBuilt
	if state.present {
		if _, err := db.ExecContext(ctx,
			"DROP INDEX "+qualify(state.schema, name)); err != nil {
			return "", fmt.Errorf("drop the invalid index %s: %w", name, err)
		}
		outcome = embedbackend.IndexRebuilt
	}

	statement, err := createIndexStatement(spec, objects.Index.Name, objects.Index.Operator)
	if err != nil {
		return "", err
	}
	if _, err := db.ExecContext(ctx, statement); err != nil {
		// A concurrent build that fails leaves an invalid index behind AND
		// returns the error, so the leftover is not silent -- it is picked up
		// by the check above on the next run, which is the only moment it is
		// observable. There is deliberately no read-back here: this statement
		// cannot both succeed and leave an unusable index, so a check for that
		// would be an answer nothing can produce, and no fixture could measure
		// it.
		return "", fmt.Errorf("build the index %s: %w", name, err)
	}
	return outcome, nil
}

// catalogIndex records whether the named index belongs to the target and is usable.
type catalogIndex struct {
	present, valid, wrongTarget   bool
	schema, method, operatorClass string
}

// indexState checks the same binding for build, verification and retirement.
// Resolve the table first. With an unqualified target, an index of the
// same name can occur earlier on search_path than the table itself.
func indexState(ctx context.Context, db queryRower, schema, table, column, name string) (catalogIndex, error) {
	const query = `SELECT ns.nspname, am.amname, i.indisvalid,
		COALESCE((SELECT opc.opcname FROM pg_opclass opc WHERE opc.oid = i.indclass[0]), ''),
		NOT EXISTS (SELECT 1 FROM pg_attribute a
			WHERE a.attrelid = i.indrelid AND a.attrelid = target.oid
			AND i.indnkeyatts = 1 AND a.attnum = i.indkey[0] AND a.attname = $3 AND NOT a.attisdropped)
		FROM pg_index i
		JOIN pg_class ic ON ic.oid = i.indexrelid
		JOIN pg_am am ON am.oid = ic.relam
		JOIN pg_namespace ns ON ns.oid = ic.relnamespace
		JOIN pg_class target ON target.relnamespace = ns.oid
		WHERE ic.relname = $1 AND target.oid = to_regclass($2)`
	var state catalogIndex
	err := db.QueryRowContext(ctx, query, name, qualify(schema, table), column).
		Scan(&state.schema, &state.method, &state.valid, &state.operatorClass, &state.wrongTarget)
	if errors.Is(err, sql.ErrNoRows) {
		return catalogIndex{}, nil
	}
	if err != nil {
		return catalogIndex{}, fmt.Errorf("read the index %s: %w", name, err)
	}
	state.present = true
	return state, nil
}

func createIndexStatement(spec embedgen.Spec, name, operatorClass string) (string, error) {
	options, err := indexWithClause(spec.Target.IndexOptions)
	if err != nil {
		return "", err
	}
	// #nosec G201 -- every interpolation is either a derived name through
	// quoteIdentifier, a method and operator class from the specification's own
	// validated enumeration, or an option pair refused unless it matches
	// indexOptionName and indexOptionValue.
	return fmt.Sprintf("CREATE INDEX CONCURRENTLY %s ON %s USING %s (%s %s)%s",
		quoteIdentifier(name), qualify(spec.Target.Schema, spec.Target.Table),
		spec.Target.IndexMethod,
		quoteIdentifier(spec.Target.Column), operatorClass, options), nil
}

// indexOptionName and indexOptionValue are what an option may be.
//
// pgvector's build options are all numbers -- lists, m, ef_construction -- and
// an option reaches SQL as text rather than as a parameter, because PostgreSQL
// takes no parameter in a WITH clause. So the shapes are refused rather than
// escaped: anything that is not a bare identifier and a number is not an option
// this knows how to place, and guessing would put author-controlled text in a
// statement.
var (
	indexOptionName  = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)
	indexOptionValue = regexp.MustCompile(`^[0-9]+$`)
)

// indexWithClause renders the build options, in name order.
//
// Sorted because a map has no order and a statement that differs run to run is
// one nobody can compare against what a database reports.
func indexWithClause(options map[string]string) (string, error) {
	if len(options) == 0 {
		return "", nil
	}
	names := make([]string, 0, len(options))
	for name := range options {
		names = append(names, name)
	}
	slices.Sort(names)

	pairs := make([]string, 0, len(names))
	for _, name := range names {
		value := strings.TrimSpace(options[name])
		if !indexOptionName.MatchString(name) {
			return "", fmt.Errorf(
				"index option %q is not a name this can place in a WITH clause: "+
					"an option is a lower-case identifier", name)
		}
		if !indexOptionValue.MatchString(value) {
			return "", fmt.Errorf(
				"index option %s = %q is not a value this can place in a WITH clause: "+
					"pgvector's build options are whole numbers", name, value)
		}
		pairs = append(pairs, name+" = "+value)
	}
	return " WITH (" + strings.Join(pairs, ", ") + ")", nil
}
