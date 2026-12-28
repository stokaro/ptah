package embedpg

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"ptah.run/internal/embedbackend"
	"ptah.run/internal/embedgen"
)

// ColumnExists reports whether a column is there.
//
// Asked of the catalog rather than inferred from a failed query, because a
// query that failed for another reason -- a permission, a typo in the schema --
// would answer "no" and the plan would propose creating a column that is
// already there.
func ColumnExists(ctx context.Context, db *sql.DB, schema, table, column string) (bool, error) {
	const query = `SELECT EXISTS (
		SELECT 1 FROM pg_catalog.pg_attribute
		WHERE attrelid = to_regclass($1) AND attname = $2 AND attnum > 0 AND NOT attisdropped)`
	var exists bool
	if err := db.QueryRowContext(ctx, query, qualify(schema, table), column).Scan(&exists); err != nil {
		return false, fmt.Errorf("read whether %s.%s exists: %w", table, column, err)
	}
	return exists, nil
}

// CountRows counts the source rows in scope.
//
// It returns a negative number rather than an error when the table is not there
// yet, because "the source does not exist" is a fact the plan reports as
// unknown rather than a reason to refuse to plan. It returns a negative number
// for a filtered source too when the options do not let it run the filter.
//
// The count runs in a read-only transaction: a filter, a view or a row security
// policy that writes is refused by the server. A failed count is an
// [embedbackend.RowReadError].
func CountRows(
	ctx context.Context, db *sql.DB, spec embedgen.Spec, options embedbackend.MeasureOptions,
) (int64, error) {
	exists, err := tableExists(ctx, db, spec.Source.Schema, spec.Source.Table)
	if err != nil {
		return -1, err
	}
	if !exists {
		return -1, nil
	}
	source, err := NewSource(db, spec)
	if err != nil {
		return -1, err
	}
	filter := strings.TrimSpace(spec.Source.Filter)
	if filter != "" && !options.RunFilter {
		return -1, nil
	}
	// #nosec G201 -- PostgreSQL takes no bind parameter for a relation name.
	// The table comes from the specification and goes through quoteIdentifier;
	// the filter is SQL the caller chose to run, which is what the field is for.
	query := fmt.Sprintf("SELECT COUNT(*) FROM %s", source.qualifiedTable())
	if filter != "" {
		query += " WHERE (" + filter + ")"
	}
	count, err := countReadOnly(ctx, db, query)
	if err != nil {
		return -1, fmt.Errorf("count %s: %w", spec.Source.Table,
			&embedbackend.RowReadError{Table: spec.Source.Table, Err: err})
	}
	return count, nil
}

// countReadOnly runs a counting query that may not write.
func countReadOnly(ctx context.Context, db *sql.DB, query string) (int64, error) {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()
	var count int64
	if err := tx.QueryRowContext(ctx, query).Scan(&count); err != nil {
		return 0, err
	}
	return count, nil
}

// SourceTableExists reports whether the table the specification reads from is
// there.
//
// The measurement already existed inside [CountRows], where a missing table
// produced a negative count and the plan reported it as an unknown ROW COUNT --
// a fact about cost, printed where the absence of the table should have been
// (stokaro/ptah#2648 finding 1). Exported so the planner can ask the question
// it actually wants answered rather than infer it from a sentinel.
func SourceTableExists(ctx context.Context, db *sql.DB, spec embedgen.Spec) (bool, error) {
	return tableExists(ctx, db, spec.Source.Schema, spec.Source.Table)
}

// TargetTableExists reports whether the table the generation's column would be
// added to is there.
//
// Distinct from the column check [ColumnExists] performs: a column that is not
// there is what "prepare" is FOR, and a table that is not there is a plan that
// cannot run. Measured before the split, a specification naming an absent
// target table produced a completely clean plan -- `source.estimated_rows = 2
// (measured)`, no blocker, exit 0 -- and failed at "prepare"
// (stokaro/ptah#2648 finding 1).
func TargetTableExists(ctx context.Context, db *sql.DB, spec embedgen.Spec) (bool, error) {
	return tableExists(ctx, db, spec.Target.Schema, spec.Target.Table)
}

// VectorIndexBuildable reports whether the target database has the operator
// class the generation's index would be built with, under the access method the
// specification names.
//
// Both halves matter and only asking one is how the plan promised an index that
// could not be built. `vector_index` says the server can build vector indexes
// at all; this says it can build THIS one. Measured against pgvector 0.8.1:
// `sparsevec_cosine_ops` exists and `hnsw` takes it, while `ivfflat` has no
// sparsevec class at all and refuses with `operator class
// "sparsevec_cosine_ops" does not exist for access method "ivfflat"` --
// reported by the plan as `target.capability.vector_index = true (measured)`
// with no blocker, after which the run completed prepare, backfill and catchup
// and died at index, the whole provider bill for the corpus already paid
// (stokaro/ptah#2648 finding 1).
//
// A specification whose representation and metric have no class at all is a
// different answer: that is knowable offline, [embedgen.Spec.OperatorClass]
// gives it, and the error is returned rather than turned into a false.
func VectorIndexBuildable(ctx context.Context, db *sql.DB, spec embedgen.Spec) (bool, error) {
	// A specification declaring no index method asks for no index, which
	// [embedgen.Spec.TargetObjects] answers by emitting none. There is nothing
	// for the target to be unable to build, and a check that refused this would
	// refuse every generation that deliberately has no index.
	if strings.TrimSpace(spec.Target.IndexMethod) == "" {
		return true, nil
	}
	class, err := spec.OperatorClass()
	if err != nil {
		return false, err
	}
	const query = `SELECT EXISTS (
		SELECT 1 FROM pg_opclass o JOIN pg_am a ON a.oid = o.opcmethod
		WHERE a.amname = $1 AND o.opcname = $2)`
	var buildable bool
	if err := db.QueryRowContext(ctx, query,
		spec.Target.IndexMethod, class).Scan(&buildable); err != nil {
		return false, fmt.Errorf("read whether %s takes %s: %w",
			spec.Target.IndexMethod, class, err)
	}
	return buildable, nil
}

// tableExists reports whether a table is there.
func tableExists(ctx context.Context, db *sql.DB, schema, table string) (bool, error) {
	const query = `SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_class
		WHERE oid = to_regclass($1) AND relkind IN ('r', 'p', 'f', 'v', 'm'))`
	var exists bool
	if err := db.QueryRowContext(ctx, query, qualify(schema, table)).Scan(&exists); err != nil {
		return false, fmt.Errorf("read whether %s exists: %w", table, err)
	}
	return exists, nil
}

// VectorCapabilities reports what the server can do with vectors.
//
// A key is absent from the answer only when it could not be established at all.
// Present-and-false is "asked, and no", which the plan reports differently: one
// refuses a database that would have worked, the other promises one that will
// not.
func VectorCapabilities(ctx context.Context, db *sql.DB) (map[string]bool, error) {
	installed, err := extensionInstalled(ctx, db, "vector")
	if err != nil {
		return nil, err
	}
	capabilities := map[string]bool{"vector_type": installed}
	if !installed {
		// Without the extension there is no index method to ask about, and
		// answering "no index" would name the wrong problem.
		return capabilities, nil
	}
	methods, err := indexMethods(ctx, db)
	if err != nil {
		return nil, err
	}
	capabilities["vector_index"] = methods > 0
	return capabilities, nil
}

// extensionInstalled reports whether an extension is installed.
func extensionInstalled(ctx context.Context, db queryRower, name string) (bool, error) {
	const query = `SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = $1)`
	var installed bool
	if err := db.QueryRowContext(ctx, query, name).Scan(&installed); err != nil {
		return false, fmt.Errorf("read whether the %s extension is installed: %w", name, err)
	}
	return installed, nil
}

// indexMethods counts the vector index methods the server offers.
func indexMethods(ctx context.Context, db *sql.DB) (int, error) {
	const query = `SELECT COUNT(*) FROM pg_am WHERE amname IN ('hnsw', 'ivfflat')`
	var count int
	if err := db.QueryRowContext(ctx, query).Scan(&count); err != nil {
		return 0, fmt.Errorf("read the available index methods: %w", err)
	}
	return count, nil
}

// pgvector accepts wider unindexed columns than its dense vector indexes.
func indexDimensionLimit(spec embedgen.Spec) error {
	method := strings.ToLower(strings.TrimSpace(spec.Target.IndexMethod))
	if method != "hnsw" && method != "ivfflat" {
		return nil
	}
	kind := strings.ToLower(strings.TrimSpace(spec.Target.Representation))
	var limit int
	var alternative string
	switch kind {
	case "vector":
		limit = 2000
		alternative = "use halfvec up to 4000 dimensions, "
	case "halfvec":
		limit = 4000
	default:
		return nil
	}
	if spec.Model.ReportedDimension <= limit {
		return nil
	}
	return fmt.Errorf("%s on %s allows at most %d dimensions, got %d: %schoose a smaller dimension or omit index_method",
		method, kind, limit, spec.Model.ReportedDimension, alternative)
}
