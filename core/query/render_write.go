package query

import (
	"errors"
	"fmt"
	"strings"

	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/descriptor"
)

// This file renders the write-side DML statements — INSERT, UPDATE, and DELETE —
// to parameterized SQL. It reuses the SELECT renderer's parameter machinery
// (selectRenderer in render_select.go) so that the whole family shares one placeholder
// numbering pass, one identifier-quoting path, and one expression renderer. A
// value can therefore never become an identifier, an identifier can never break
// out of its quotes, and placeholder numbering is a single left-to-right pass —
// INSERT binds row by row; UPDATE binds every SET value before any WHERE value;
// DELETE binds its WHERE values — so callers never manage indices by hand.

// RenderInsert renders an INSERT statement to parameterized SQL for the given
// dialect, returning the SQL text and its positional arguments. It renders for
// the dialect's current release line, the capabilities
// capability.ForDialect returns; [RenderInsertWithCapabilities] renders for a
// line the caller names.
//
// Every value in every row is emitted as a placeholder and returned in args,
// never interpolated; placeholders are numbered row by row, left to right, in the
// dialect's style ($1, $2, … for the PostgreSQL family; ? for MySQL, MariaDB,
// SQLite, and ClickHouse; @p1, @p2, … for SQL Server; :1, :2, … for Oracle;
// $p1, $p2, … for YDB, whose arguments are sql.NamedArg values of those
// names). The table and column names are quoted for the dialect. An optional
// RETURNING clause is emitted only where the target has
// capability.ReturningClause; elsewhere a non-empty RETURNING is an error
// rather than a clause quietly dropped from the statement.
// [InsertBuilder.Returning] records why each dialect falls where it does.
//
// A statement built by [UpsertInto] renders as YDB's UPSERT INTO and is
// refused on every other dialect, and an ON CONFLICT clause is refused on
// YDB, which has none.
//
// It returns an error for a nil statement, an unsupported dialect, a missing
// table, an empty column list, an empty row list, or a row whose length does not
// match the column count.
func RenderInsert(stmt *InsertStatement, dialect string) (string, []any, error) {
	return RenderInsertWithCapabilities(stmt, dialect, defaultCapabilities(dialect))
}

// RenderInsertWithCapabilities renders an INSERT statement as [RenderInsert]
// does, for a target whose release line has caps. caps decides RETURNING on
// every dialect, and on YDB everything [RenderSelectWithCapabilities] lists
// for the SELECT an INSERT reads its rows from.
func RenderInsertWithCapabilities(
	stmt *InsertStatement,
	dialect string,
	caps capability.Capabilities,
) (string, []any, error) {
	if stmt == nil {
		return "", nil, errors.New("renderer: nil insert statement")
	}
	r, err := newWriteRenderer(dialect, "INSERT", caps)
	if err != nil {
		return "", nil, err
	}
	if err := r.renderInsert(stmt); err != nil {
		return "", nil, err
	}
	return r.buf.String(), r.args, nil
}

// RenderUpdate renders an UPDATE statement to parameterized SQL for the given
// dialect, returning the SQL text and its positional arguments. It renders for
// the dialect's current release line; [RenderUpdateWithCapabilities] renders
// for a line the caller names.
//
// SET values are bound before WHERE values, matching emission order, so
// placeholder numbering is a single left-to-right pass. Table and column names
// are quoted; every value is bound. An optional RETURNING clause is emitted only
// where the dialect supports it.
//
// A whole-table UPDATE is a footgun, so a statement with no WHERE clause is
// rejected unless it is explicitly marked Unconditional. It also returns an error
// for a nil statement, an unsupported dialect, a missing table, an empty SET
// list, an assignment with an empty column or nil value, or a RETURNING clause on
// a dialect that cannot execute one.
func RenderUpdate(stmt *UpdateStatement, dialect string) (string, []any, error) {
	return RenderUpdateWithCapabilities(stmt, dialect, defaultCapabilities(dialect))
}

// RenderUpdateWithCapabilities renders an UPDATE statement as [RenderUpdate]
// does, for a target whose release line has caps. caps decides RETURNING on
// every dialect: YDB 25.1 and 25.2 lack capability.ReturningClause, so an
// UPDATE with RETURNING is refused for them, and the YDB lines after them
// render it.
func RenderUpdateWithCapabilities(
	stmt *UpdateStatement,
	dialect string,
	caps capability.Capabilities,
) (string, []any, error) {
	if stmt == nil {
		return "", nil, errors.New("renderer: nil update statement")
	}
	r, err := newWriteRenderer(dialect, "UPDATE", caps)
	if err != nil {
		return "", nil, err
	}
	if err := r.renderUpdate(stmt); err != nil {
		return "", nil, err
	}
	return r.buf.String(), r.args, nil
}

// RenderDelete renders a DELETE statement to parameterized SQL for the given
// dialect, returning the SQL text and its positional arguments. It renders for
// the dialect's current release line; [RenderDeleteWithCapabilities] renders
// for a line the caller names.
//
// The table name is quoted and every WHERE value is bound. An optional RETURNING
// clause is emitted only where the dialect supports it.
//
// As with UPDATE, a WHERE-less whole-table DELETE is rejected unless the
// statement is explicitly marked Unconditional. It also returns an error for a
// nil statement, an unsupported dialect, a missing table, or a RETURNING clause
// on a dialect that cannot execute one.
func RenderDelete(stmt *DeleteStatement, dialect string) (string, []any, error) {
	return RenderDeleteWithCapabilities(stmt, dialect, defaultCapabilities(dialect))
}

// RenderDeleteWithCapabilities renders a DELETE statement as [RenderDelete]
// does, for a target whose release line has caps. caps decides RETURNING on
// every dialect.
func RenderDeleteWithCapabilities(
	stmt *DeleteStatement,
	dialect string,
	caps capability.Capabilities,
) (string, []any, error) {
	if stmt == nil {
		return "", nil, errors.New("renderer: nil delete statement")
	}
	r, err := newWriteRenderer(dialect, "DELETE", caps)
	if err != nil {
		return "", nil, err
	}
	if err := r.renderDelete(stmt); err != nil {
		return "", nil, err
	}
	return r.buf.String(), r.args, nil
}

// newWriteRenderer builds a parameter renderer for a write statement, reusing the
// SELECT renderer's dialect resolution and placeholder numbering (bind),
// identifier quoting (quote / writeQualifiedIdent / writeTableRef), and
// expression rendering (renderExpr). kind names the statement in the
// unsupported-dialect error.
func newWriteRenderer(dialect, kind string, caps capability.Capabilities) (*selectRenderer, error) {
	described, declared, ok := lookupDialect(dialect)
	if !ok {
		return nil, fmt.Errorf("renderer: %s rendering is not supported for dialect %q", kind, dialect)
	}
	if err := refuseUnportableWrite(described.Query, kind); err != nil {
		return nil, err
	}
	return newDescribedRenderer(described, declared, caps), nil
}

// refuseUnportableWrite refuses a verb whose portable spelling the dialect does
// not execute, by an ENGINE reason rather than by the generic
// dialect-not-taught refusal. The dialect's descriptor states the reason
// (descriptor.Query.UpdateRefusal).
//
// ClickHouse is the only such case today, and only for UPDATE. A plain UPDATE
// runs there only on a table with a materialized _block_number column, a
// per-table setting a statement cannot declare; its own spelling, ALTER TABLE
// … UPDATE, is a mutation applied asynchronously and outside any transaction.
// Emitting the mutation spelling from a portable builder would give one
// dialect silently different semantics behind an API whose other dialects
// apply the row change before the call returns, so the verb is refused with
// the reason (stokaro/ptah#941). DELETE runs there as written: lightweight
// delete has been on by default since 23.3. SELECT and INSERT are ordinary
// statements and are unaffected.
func refuseUnportableWrite(described descriptor.Query, kind string) error {
	if kind != "UPDATE" || described.UpdateRefusal == "" {
		return nil
	}
	return errors.New("renderer: " + described.UpdateRefusal)
}

func (r *selectRenderer) renderInsert(stmt *InsertStatement) error {
	if strings.TrimSpace(stmt.Table) == "" {
		return errors.New("renderer: insert statement requires a table")
	}
	if len(stmt.Columns) == 0 {
		return errors.New("renderer: insert statement requires at least one column")
	}
	if len(stmt.Rows) > 0 && stmt.Select != nil {
		return errors.New(
			"renderer: insert statement has both VALUES rows and a SELECT source; " +
				"they are alternatives, and choosing one would insert rows the caller did not ask for")
	}
	if len(stmt.Rows) == 0 && stmt.Select == nil {
		return errors.New("renderer: insert statement requires at least one row or a SELECT source")
	}
	if err := r.checkUpsert(stmt); err != nil {
		return err
	}
	source := stmt.Select
	if source != nil && r.query.WithBeforeInsert && len(source.With) > 0 {
		if err := r.renderWith(source.With); err != nil {
			return err
		}
		body := *source
		body.With = nil
		source = &body
	}

	if stmt.Upsert {
		r.buf.WriteString("UPSERT INTO ")
	} else {
		r.buf.WriteString("INSERT INTO ")
	}
	r.writeTableRef(stmt.Schema, stmt.Table, "")
	r.buf.WriteString(" (")
	if err := r.writeInsertColumns(stmt.Columns); err != nil {
		return err
	}
	r.buf.WriteString(")")
	if stmt.Select != nil {
		if err := r.writeInsertSelect(stmt.Columns, source, stmt.OnConflict); err != nil {
			return err
		}
	} else {
		if err := r.writeInsertRows(stmt.Columns, stmt.Rows); err != nil {
			return err
		}
	}
	if err := r.renderOnConflict(stmt); err != nil {
		return err
	}
	return r.renderReturning(stmt.Returning)
}

// writeInsertSelect writes the SELECT that supplies the inserted rows.
//
// The projection is checked against the column list first. The server enforces
// the same rule, but its error names neither the target columns nor the query
// -- `INSERT has more expressions than target columns` is all a caller gets --
// and the builder is holding both sides, so it can say which is which.
//
// A star projection is refused rather than counted: `SELECT *` supplies however
// many columns the source table happens to have today, so a statement that
// matches now breaks the next time somebody adds a column to that table, with
// nothing in this statement changed (stokaro/ptah#941).
func (r *selectRenderer) writeInsertSelect(columns []string, query *SelectStatement, conflict *OnConflict) error {
	if len(query.Columns) == 0 {
		return errors.New(
			"renderer: the SELECT supplying an INSERT must project its columns explicitly; " +
				"a star projection supplies whatever the source table has today")
	}
	if len(query.Columns) != len(columns) {
		return fmt.Errorf(
			"renderer: the SELECT supplying an INSERT projects %d column(s) for %d target column(s)",
			len(query.Columns), len(columns))
	}
	r.buf.WriteString(" ")
	return r.renderSelect(query, conflict)
}

// checkUpsert refuses an UPSERT where the dialect has no such statement, and
// one that also carries an ON CONFLICT clause.
//
// UPSERT INTO is YDB's statement (descriptor.UpsertInto): it writes each row
// over the row with the same primary key, keeping the columns the statement
// does not name, and inserts it where there is none. The other dialects say
// the same thing only by naming the key in an ON CONFLICT clause, and the
// builder does not know a table's key, so it refuses rather than guess one.
func (r *selectRenderer) checkUpsert(stmt *InsertStatement) error {
	if !stmt.Upsert {
		return nil
	}
	if r.query.Upsert != descriptor.UpsertInto {
		return r.refuseUpsert()
	}
	if stmt.OnConflict != nil {
		return errors.New(
			"renderer: an UPSERT carries no ON CONFLICT clause: it already writes each row over the row " +
				"with the same primary key")
	}
	return nil
}

// refuseUpsert names the clause to use instead where the dialect has one.
func (r *selectRenderer) refuseUpsert() error {
	const refusal = "renderer: %s has no UPSERT statement: UPSERT INTO is YDB's"
	switch r.query.Upsert {
	case descriptor.UpsertOnConflict:
		return fmt.Errorf(refusal+", and here an upsert names the key it watches; use OnConflictDoUpdate", r.dialect)
	case descriptor.UpsertOnDuplicateKey:
		return fmt.Errorf(refusal+", and here an upsert fires for every unique key; "+
			"use OnConflictDoUpdate without naming a key", r.dialect)
	default:
		return fmt.Errorf(refusal+", and this builder emits no upsert for %s", r.dialect, r.dialect)
	}
}

// renderOnConflict writes the upsert clause in the dialect's own spelling, or
// refuses the combination the dialect cannot express. The spelling is the
// dialect's descriptor.Query.Upsert.
//
// The refusals are the substance. PostgreSQL and SQLite watch the constraint
// the caller NAMED; MySQL and MariaDB watch every unique key on the table and
// have no syntax for narrowing that. So a clause carrying a conflict target is
// refused on the MySQL family rather than rendered into one that fires on keys
// the caller never mentioned -- a statement that inserts correctly in testing
// and overwrites the wrong row the first time a second unique index exists.
//
// A dialect with no clause the builder writes is refused with the reason its
// descriptor gives (descriptor.Query.UpsertRefusal): SQL Server spells an
// upsert as MERGE, ClickHouse has no upsert statement, and YDB writes UPSERT
// INTO in place of a clause (stokaro/ptah#941).
func (r *selectRenderer) renderOnConflict(stmt *InsertStatement) error {
	clause := stmt.OnConflict
	if clause == nil {
		return nil
	}
	if clause.DoNothing && len(clause.Update) > 0 {
		return errors.New("renderer: ON CONFLICT cannot both do nothing and update")
	}
	if !clause.DoNothing && len(clause.Update) == 0 {
		return errors.New(
			"renderer: ON CONFLICT updates no column; use DoNothing to discard a colliding row")
	}
	for _, group := range [][]string{clause.Columns, clause.Update} {
		for _, name := range group {
			if strings.TrimSpace(name) == "" {
				return errors.New("renderer: ON CONFLICT column has an empty name")
			}
		}
	}
	switch r.query.Upsert {
	case descriptor.UpsertOnConflict:
		return r.renderOnConflictTarget(clause)
	case descriptor.UpsertOnDuplicateKey:
		return r.renderOnDuplicateKey(stmt)
	default:
		if r.query.UpsertRefusal != "" {
			return errors.New("renderer: " + r.query.UpsertRefusal)
		}
		return fmt.Errorf("renderer: %s has no upsert statement this builder emits", r.dialect)
	}
}

// renderOnConflictTarget writes the PostgreSQL and SQLite spelling, where the
// proposed row is named `excluded`.
func (r *selectRenderer) renderOnConflictTarget(clause *OnConflict) error {
	// Both engines allow the target to be omitted only for DO NOTHING. A bare
	// `ON CONFLICT DO UPDATE` is a syntax error on each -- the server has no way
	// to know which index's collision the SET applies to -- so it is refused
	// here rather than emitted and rejected at execution.
	if !clause.DoNothing && len(clause.Columns) == 0 {
		return fmt.Errorf(
			"renderer: %s requires a conflict target for DO UPDATE: name the columns whose "+
				"unique index the insert watches, or use DoNothing, which accepts no target",
			r.dialect)
	}
	r.buf.WriteString(" ON CONFLICT")
	if len(clause.Columns) > 0 {
		r.buf.WriteString(" (")
		for i, name := range clause.Columns {
			if i > 0 {
				r.buf.WriteString(", ")
			}
			r.buf.WriteString(r.quote(name))
		}
		r.buf.WriteString(")")
	}
	if clause.DoNothing {
		r.buf.WriteString(" DO NOTHING")
		return nil
	}
	r.buf.WriteString(" DO UPDATE SET ")
	for i, name := range clause.Update {
		if i > 0 {
			r.buf.WriteString(", ")
		}
		r.buf.WriteString(r.quote(name))
		r.buf.WriteString(" = excluded.")
		r.buf.WriteString(r.quote(name))
	}
	return nil
}

// renderOnDuplicateKey writes the MySQL-family spelling, where the proposed row
// is read back with VALUES().
//
// A conflict TARGET is refused here rather than dropped: ON DUPLICATE KEY fires
// for every unique key on the table, so honoring the clause while ignoring the
// columns it named would widen what the caller asked for.
func (r *selectRenderer) renderOnDuplicateKey(stmt *InsertStatement) error {
	clause, inserted := stmt.OnConflict, stmt.Columns
	if len(clause.Columns) > 0 {
		return fmt.Errorf(
			"renderer: %s cannot scope an upsert to named columns: ON DUPLICATE KEY UPDATE "+
				"fires for every unique key on the table, so a conflict target would be ignored "+
				"and the statement would overwrite on keys the caller did not name", r.dialect)
	}
	if clause.DoNothing {
		// MySQL has no DO NOTHING. Assigning a column to itself is the
		// documented idiom, and it is written out rather than hidden: it keeps
		// the row untouched while still consuming the duplicate.
		if len(inserted) == 0 {
			return errors.New("renderer: ON CONFLICT DO NOTHING needs a column to hold steady")
		}
		name := inserted[0]
		r.buf.WriteString(" ON DUPLICATE KEY UPDATE ")
		qualifier := ""
		if stmt.Select != nil {
			qualifier = stmt.Table
		}
		r.writeQualifiedIdent(qualifier, name)
		r.buf.WriteString(" = ")
		r.writeQualifiedIdent(qualifier, name)
		return nil
	}
	r.buf.WriteString(" ON DUPLICATE KEY UPDATE ")
	for i, name := range clause.Update {
		if i > 0 {
			r.buf.WriteString(", ")
		}
		r.buf.WriteString(r.quote(name))
		r.buf.WriteString(" = VALUES(")
		r.buf.WriteString(r.quote(name))
		r.buf.WriteString(")")
	}
	return nil
}

// writeInsertColumns writes the parenthesized column list. Each name is quoted
// for the dialect; a blank name is rejected. Names are quoted verbatim, matching
// how the SELECT projection quotes a column, so the empty check trims but the
// output does not.
func (r *selectRenderer) writeInsertColumns(columns []string) error {
	for i, col := range columns {
		if strings.TrimSpace(col) == "" {
			return errors.New("renderer: insert column has an empty name")
		}
		if i > 0 {
			r.buf.WriteString(", ")
		}
		r.buf.WriteString(r.quote(col))
	}
	return nil
}

// writeInsertRows writes the comma-separated VALUES rows, binding each value in
// order so args match placeholder numbering row by row. A row whose length does
// not match the column count is rejected rather than emitted, so ragged input
// fails cleanly instead of producing a mismatched INSERT.
func (r *selectRenderer) writeInsertRows(columns []string, rows [][]Expression) error {
	prefix, separator, suffix := " VALUES (", ", (", ")"
	if len(rows) > 1 && r.query.InsertRowsFromDual {
		prefix, separator, suffix = " SELECT ", " UNION ALL SELECT ", " FROM dual"
	}
	r.buf.WriteString(prefix)
	for i, row := range rows {
		if len(row) != len(columns) {
			return fmt.Errorf("renderer: insert row %d has %d values but there are %d columns", i+1, len(row), len(columns))
		}
		if i > 0 {
			r.buf.WriteString(separator)
		}
		for j, value := range row {
			if j > 0 {
				r.buf.WriteString(", ")
			}
			if err := r.renderExpr(value); err != nil {
				return err
			}
		}
		r.buf.WriteString(suffix)
	}
	return nil
}

func (r *selectRenderer) renderUpdate(stmt *UpdateStatement) error {
	if strings.TrimSpace(stmt.Table) == "" {
		return errors.New("renderer: update statement requires a table")
	}
	if len(stmt.Set) == 0 {
		return errors.New("renderer: update statement requires at least one assignment")
	}
	if stmt.Where == nil && !stmt.Unconditional {
		return errors.New("renderer: update without a WHERE clause must be marked unconditional")
	}

	r.buf.WriteString("UPDATE ")
	r.writeTableRef(stmt.Schema, stmt.Table, "")
	r.buf.WriteString(" SET ")
	if err := r.writeAssignments(stmt.Set); err != nil {
		return err
	}
	if stmt.Where != nil {
		r.buf.WriteString(" WHERE ")
		if err := r.renderExpr(stmt.Where); err != nil {
			return err
		}
	}
	return r.renderReturning(stmt.Returning)
}

// writeAssignments writes the SET list, binding each value after its quoted
// column. Because SET renders before WHERE, these values are numbered first.
func (r *selectRenderer) writeAssignments(assignments []Assignment) error {
	for i := range assignments {
		if strings.TrimSpace(assignments[i].Column) == "" {
			return errors.New("renderer: assignment has an empty column")
		}
		if assignments[i].Value == nil {
			return errors.New("renderer: assignment has a nil value")
		}
		if i > 0 {
			r.buf.WriteString(", ")
		}
		r.buf.WriteString(r.quote(assignments[i].Column))
		r.buf.WriteString(" = ")
		if err := r.renderExpr(assignments[i].Value); err != nil {
			return err
		}
	}
	return nil
}

func (r *selectRenderer) renderDelete(stmt *DeleteStatement) error {
	if strings.TrimSpace(stmt.Table) == "" {
		return errors.New("renderer: delete statement requires a table")
	}
	if stmt.Where == nil && !stmt.Unconditional {
		return errors.New("renderer: delete without a WHERE clause must be marked unconditional")
	}

	r.buf.WriteString("DELETE FROM ")
	r.writeTableRef(stmt.Schema, stmt.Table, "")
	if stmt.Where != nil {
		r.buf.WriteString(" WHERE ")
		if err := r.renderExpr(stmt.Where); err != nil {
			return err
		}
	}
	return r.renderReturning(stmt.Returning)
}

// renderReturning appends a RETURNING clause when cols is non-empty, and only for
// a target that can execute one. Each column is quoted like any other
// identifier; a blank or "*" column is rejected because RETURNING here projects
// named columns, not a star.
//
// The target's capability.ReturningClause decides, which is one key for the
// three write statements. RETURNING runs on the PostgreSQL family (always),
// SQLite (since 3.35, 2021) and YDB (from 25.3). MySQL has no RETURNING at
// all, and MariaDB supports it only for INSERT and DELETE, not UPDATE — so,
// to keep one rule across all three write statements, both MySQL and MariaDB
// lack the key and a non-empty RETURNING is rejected there rather than emitted
// as SQL the engine cannot run. YDB 25.1 and 25.2 lack it for the same kind of
// reason: UPDATE ... RETURNING fails there on a table with a unique index.
func (r *selectRenderer) renderReturning(cols []ColumnRef) error {
	if len(cols) == 0 {
		return nil
	}
	if !r.caps.Has(capability.ReturningClause) {
		return capabilityRefusal(r.dialect, capability.ReturningClause, "RETURNING")
	}
	r.buf.WriteString(" RETURNING ")
	for i := range cols {
		if strings.TrimSpace(cols[i].Name) == "" {
			return errors.New("renderer: RETURNING column has an empty name")
		}
		if strings.TrimSpace(cols[i].Name) == "*" {
			return errors.New("renderer: RETURNING does not support a star column")
		}
		if i > 0 {
			r.buf.WriteString(", ")
		}
		r.writeQualifiedIdent(cols[i].Qualifier, cols[i].Name)
	}
	return nil
}
