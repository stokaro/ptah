package embedpg

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"ptah.run/internal/embedbackend"
	"ptah.run/internal/embeddigest"
	"ptah.run/internal/embedgen"
)

// targetRefusal says why a generation cannot use the storage its specification
// names, and is empty when it can. `prepare` refuses with it before it changes
// anything, and the plan reports it as a blocker.
//
// A relation Ptah would create is held to the ownership rule, and one the
// application maintains to the rules of the columns that are already on it.
//
// A plan is asked for before `prepare` would accept the specification, so a
// specification that cannot describe its column yet, such as one with no
// reported dimension, is checked too: only the vector column's type is left
// unjudged.
func targetRefusal(ctx context.Context, db queryRower, spec embedgen.Spec) (string, error) {
	if strings.TrimSpace(spec.Target.Table) == "" || strings.TrimSpace(spec.Target.Column) == "" {
		return "", nil
	}
	table := qualify(spec.Target.Schema, spec.Target.Table)
	if spec.Target.Layout.OwnsTable() {
		return ownedTableRefusal(ctx, db, table, embedgen.TableComment(spec.Identity().Digest))
	}
	return existingColumnsRefusal(ctx, db, spec, table)
}

// vectorColumnType is the type the generation's vector column needs, or empty
// when the specification cannot describe the column.
func vectorColumnType(spec embedgen.Spec) string {
	objects, err := spec.TargetObjects()
	if err != nil {
		return ""
	}
	return objects.Column.Type
}

// columnAdditions are the vector column and the bookkeeping columns beside it,
// with the type a column of that name has to have to be used. An empty type is
// one nothing can state yet.
func columnAdditions(spec embedgen.Spec) []struct{ name, kind string } {
	additions := []struct{ name, kind string }{{spec.Target.Column, vectorColumnType(spec)}}
	for _, suffix := range MetadataSuffixes() {
		additions = append(additions, struct{ name, kind string }{spec.Target.Column + suffix, "text"})
	}
	return additions
}

// existingColumnsRefusal judges the columns of these names that are already on
// the table.
//
// `ADD COLUMN IF NOT EXISTS` adopts whatever column has the name, and the write
// path then fills it: an application's own vectors are replaced in place, with
// no previous generation to go back to (stokaro/ptah#8921). Ptah records the
// generation on every row it writes anything into, so a row holding a vector or
// bookkeeping with no generation was written by somebody else.
func existingColumnsRefusal(
	ctx context.Context, db queryRower, spec embedgen.Spec, table string,
) (string, error) {
	refusal, err := notATableRefusal(ctx, db, spec, table)
	if err != nil || refusal != "" {
		return refusal, err
	}

	column := spec.Target.Column
	generationColumn := column + GenerationSuffix
	present := make(map[string]bool)
	for _, wanted := range columnAdditions(spec) {
		kind, found, err := columnType(ctx, db, table, wanted.name)
		if err != nil {
			return "", err
		}
		if !found {
			continue
		}
		present[wanted.name] = true
		if wanted.kind != "" && !strings.EqualFold(kind, wanted.kind) && !unboundedText(kind, wanted.kind) {
			return fmt.Sprintf("column %q on %s is %s and this generation needs %s: give this "+
				"generation its own target.column", wanted.name, spec.Target.Table, kind, wanted.kind), nil
		}
	}

	written, err := foreignValueRefusal(ctx, db, spec, table, present)
	if err != nil || written != "" || !present[generationColumn] {
		return written, err
	}
	return otherGenerationRefusal(ctx, db, spec, table)
}

// notATableRefusal refuses a view, which takes no column of its own. It is
// asked before any row is read: reading a view runs what it is defined as,
// which can write or fail with a value from another table in its message.
func notATableRefusal(
	ctx context.Context, db queryRower, spec embedgen.Spec, table string,
) (string, error) {
	const query = `SELECT EXISTS (SELECT 1 FROM pg_class
		WHERE oid = to_regclass($1) AND relkind IN ('v', 'm'))`
	var view bool
	if err := db.QueryRowContext(ctx, query, table).Scan(&view); err != nil {
		return "", fmt.Errorf("read what kind of relation %s is: %w", table, err)
	}
	if !view {
		return "", nil
	}
	return fmt.Sprintf("%s is a view, and a generation adds its columns to a table: name the table "+
		"in target.table", spec.Target.Table), nil
}

// unboundedText reports a bookkeeping column declared as character varying
// without a length, which holds what a text column holds.
func unboundedText(got, want string) bool {
	return want == "text" && got == "character varying"
}

// columnType answers a column's type, or false when the table has no such
// column.
func columnType(ctx context.Context, db queryRower, table, column string) (string, bool, error) {
	const query = `SELECT format_type(a.atttypid, a.atttypmod)
		FROM pg_attribute a
		WHERE a.attrelid = to_regclass($1) AND a.attname = $2
			AND a.attnum > 0 AND NOT a.attisdropped`
	var kind string
	switch err := db.QueryRowContext(ctx, query, table, column).Scan(&kind); {
	case errors.Is(err, sql.ErrNoRows):
		return "", false, nil
	case err != nil:
		return "", false, fmt.Errorf("read %s.%s: %w", table, column, err)
	}
	return kind, true, nil
}

// foreignValueRefusal names the first column that holds a value in a row no
// generation recorded.
func foreignValueRefusal(
	ctx context.Context, db queryRower, spec embedgen.Spec, table string, present map[string]bool,
) (string, error) {
	column := spec.Target.Column
	var held []string
	for _, suffix := range []string{"", InputHashSuffix, VersionSuffix, StateSuffix} {
		if present[column+suffix] {
			held = append(held, column+suffix)
		}
	}
	if len(held) == 0 {
		return "", nil
	}
	selected := make([]string, len(held))
	conditions := make([]string, len(held))
	for index, name := range held {
		selected[index] = quoteIdentifier(name) + " IS NOT NULL"
		conditions[index] = selected[index]
	}
	// #nosec G201 -- identifiers from the specification, through quoteIdentifier.
	query := fmt.Sprintf("SELECT %s FROM %s WHERE (%s)", strings.Join(selected, ", "), table,
		strings.Join(conditions, " OR "))
	if present[column+GenerationSuffix] {
		query += " AND " + quoteIdentifier(column+GenerationSuffix) + " IS NULL"
	}

	holds := make([]bool, len(held))
	destinations := make([]any, len(held))
	for index := range holds {
		destinations[index] = &holds[index]
	}
	switch err := db.QueryRowContext(ctx, query+" LIMIT 1").Scan(destinations...); {
	case errors.Is(err, sql.ErrNoRows):
		return "", nil
	case err != nil:
		return "", fmt.Errorf("read what %s already holds: %w", table, targetRowError(spec, err))
	}
	for index, filled := range holds {
		if filled {
			return foreignValue(held[index], column, spec.Target.Table), nil
		}
	}
	return "", nil
}

// targetRowError marks err as a failed read of the target's rows: a row
// security policy or a foreign table can fail it with a value from a row in the
// server's message (stokaro/ptah#7658).
func targetRowError(spec embedgen.Spec, err error) error {
	return &embedbackend.RowReadError{Table: spec.Target.Table, Err: err}
}

// foreignValue words the refusal for a column holding what Ptah did not write.
func foreignValue(name, column, table string) string {
	held := "values"
	if name == column {
		held = "vectors"
	}
	return fmt.Sprintf("column %q on %s holds %s with no recorded generation, so Ptah did not write them "+
		"and a backfill would replace them: give this generation its own target.column", name, table, held)
}

// otherGenerationRefusal says so before any embedding is paid for.
//
// The write path refuses a row belonging to another generation, which is where
// the guarantee lives -- but it refuses one row at a time, in the middle of a
// backfill, after the provider has already been called for that batch. A
// generation whose column is somebody else's is a specification to edit, and
// the moment to learn that is before the run starts (stokaro/ptah#2391).
//
// Two generations over one table need two columns. That is Decision 6, and it
// is what makes a cutover a pointer move rather than a data migration: the
// previous generation's vectors are still there to go back to.
func otherGenerationRefusal(
	ctx context.Context, db queryRower, spec embedgen.Spec, table string,
) (string, error) {
	generationColumn := quoteIdentifier(spec.Target.Column + GenerationSuffix)
	// #nosec G201 -- identifiers from the specification, through quoteIdentifier.
	query := fmt.Sprintf(
		"SELECT DISTINCT %s FROM %s WHERE %s IS NOT NULL AND %s <> $1 LIMIT 1",
		generationColumn, table, generationColumn, generationColumn)

	var occupant string
	switch err := db.QueryRowContext(ctx, query, spec.Identity().Digest).Scan(&occupant); {
	case errors.Is(err, sql.ErrNoRows):
		return "", nil
	case err != nil:
		return "", fmt.Errorf("read the target generation: %w", targetRowError(spec, err))
	}
	// Only a digest is Ptah's to name. A column of the application's own that
	// happens to have this name holds its data, which a plan does not quote.
	held := "a generation value Ptah did not record"
	if isGenerationDigest(occupant) {
		held = "generation " + embeddigest.Short(occupant)
	}
	return fmt.Sprintf(
		"column %q on %s holds %s, and this run is generation %s: a generation "+
			"writes its own column so the previous one is still there to go back to. "+
			"Give this one its own target.column in the specification",
		spec.Target.Column, spec.Target.Table, held, spec.Identity().Short()), nil
}

// isGenerationDigest reports whether value is what Ptah records as a
// generation: a hex SHA-256 ([embeddigest.Of]).
func isGenerationDigest(value string) bool {
	decoded, err := hex.DecodeString(value)
	return err == nil && len(decoded) == sha256.Size
}

// ownedTableRefusal says why Ptah cannot adopt a relation it did not create for
// this generation, and is empty when there is no relation or it is Ptah's.
//
// A relation already there carrying no comment of ours is the application's,
// and writing our marker onto it would both destroy whatever the application's
// own comment said and authorize retirement to DROP it -- with every row the
// application keeps in it. One carrying another generation's marker is that
// generation's storage, and Decision 6 is that a generation never writes over
// another's.
func ownedTableRefusal(ctx context.Context, db queryRower, table, want string) (string, error) {
	const query = `SELECT to_regclass($1) IS NOT NULL,
		COALESCE(obj_description(to_regclass($1), 'pg_class'), '')`
	var exists bool
	var found string
	if err := db.QueryRowContext(ctx, query, table).Scan(&exists, &found); err != nil {
		return "", fmt.Errorf("read the target table %s: %w", table, err)
	}
	switch {
	case !exists, found == want:
		return "", nil
	case found == "":
		return fmt.Sprintf(
			"relation %s already exists and Ptah did not create it: under layout %q Ptah "+
				"creates the target relation and drops it when the generation is retired, "+
				"so it will not adopt one it cannot prove is its own. Name a relation that "+
				"does not exist, or use the default layout to put the columns on this one",
			table, string(embedgen.LayoutOwnTable)), nil
	default:
		return fmt.Sprintf(
			"relation %s belongs to another generation: it is commented %q and this run "+
				"wants %q. Two generations each store their own vectors, which is what makes "+
				"a cutover a pointer move rather than a data migration: give this one its own "+
				"target.table in the specification",
			table, found, want), nil
	}
}
