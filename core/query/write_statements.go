package query

// This file defines the write-side DML statement AST: INSERT, UPDATE, and
// DELETE. Like SelectStatement, these are statements rather than expressions —
// they do not implement the sealed Expression interface — because rendering a
// statement returns bound arguments alongside a SQL string. Their value and
// filter positions reuse the Expression tree from select.go (BoundValue,
// ColumnRef, Comparison, and the boolean combinators), so every value still
// reaches SQL as a placeholder and every identifier through dialect quoting.
// Render them with RenderInsert, RenderUpdate, and RenderDelete; build them
// fluently with InsertInto, Update, and DeleteFrom. The upserts this file models
// are InsertStatement.OnConflict and YDB's UPSERT INTO, InsertStatement.Upsert;
// core/ast's DDL-side UpsertNode is a separate, unrelated node.
//
// Deliberately out of scope for now, and tracked as follow-ups on issue #98: a
// WITH clause on a write statement, subqueries in a VALUES row or a SET value,
// and multi-table UPDATE / DELETE.

// Assignment is a single "column = value" pair in an UPDATE SET clause.
//
// Column is rendered as a dialect-quoted identifier; Value is an ordinary
// expression, so the query builder supplies a BoundValue and the value travels
// to the database as a placeholder rather than inline SQL.
type Assignment struct {
	// Column is the target column name, rendered as a quoted identifier.
	Column string
	// Value is the assigned value expression, typically a BoundValue.
	Value Expression
}

// InsertStatement is an INSERT INTO … VALUES … over a single table, with one or
// more value rows and an optional RETURNING projection.
//
// Every element of every row is an expression — the query builder supplies a
// BoundValue — so values are bound positionally at render time, row by row and
// left to right, and never interpolated. The renderer rejects a statement with
// no columns, no rows, or a row whose length does not match Columns, rather than
// emit invalid SQL or panic on ragged input.
type InsertStatement struct {
	// Schema optionally qualifies Table. Each identifier is quoted separately.
	Schema string
	// Table is the target table, rendered as a quoted identifier. Required.
	Table string
	// Columns is the inserted column list, each a quoted identifier. Required and
	// non-empty; every row must supply exactly one value per column.
	Columns []string
	// Rows is the list of value rows. At least one row is required unless Select
	// supplies the rows instead, and each row must have the same length as
	// Columns. Values are bound row by row, in order.
	Rows [][]Expression
	// Select supplies the inserted rows from a query rather than from literal
	// values: INSERT INTO t (a, b) SELECT x, y FROM u.
	//
	// It is mutually exclusive with Rows. A statement carrying both is a
	// contradiction rather than a merge -- VALUES and SELECT are alternative
	// sources in the grammar, and picking one silently would insert rows the
	// caller did not ask for (stokaro/ptah#941).
	//
	// The query's projection must supply one expression per column. That is the
	// server's rule rather than Ptah's, but it is checked here because the
	// mismatch is a runtime error naming neither side, and the builder knows
	// both.
	Select *SelectStatement
	// Returning is the optional RETURNING projection: the columns to return from
	// the inserted rows. An empty slice emits no RETURNING. RETURNING renders
	// only where the target has capability.ReturningClause; the renderer
	// rejects it elsewhere rather than emit SQL the engine cannot run.
	Returning []ColumnRef
	// OnConflict is the optional upsert clause. Nil emits none, and a row that
	// collides then fails the statement as it always did.
	OnConflict *OnConflict
	// Upsert writes each row over the row with the same primary key, keeping
	// the columns the statement does not name, and inserts it where there is
	// none: YDB's UPSERT INTO. It renders on YDB only, where it is how an
	// upsert is spelled; the other dialects name the key an upsert watches in
	// OnConflict instead, and refuse it. A statement carrying both Upsert and
	// OnConflict is refused.
	Upsert bool
}

// OnConflict describes what an INSERT does when a row collides with an existing
// one.
//
// # Why the shape is this and not richer
//
// The engines do not agree, and the disagreement is about MEANING rather than
// spelling. PostgreSQL and SQLite name the constraint to watch --
// `ON CONFLICT (email) DO UPDATE` fires for that key and no other. MySQL and
// MariaDB have no such target: `ON DUPLICATE KEY UPDATE` fires for ANY unique
// key on the table. So a statement naming a target means one thing on one
// engine and something broader on the other, and the renderer refuses the
// combination rather than emit it (stokaro/ptah#941).
//
// SQL Server expresses this as MERGE, a different statement with its own
// source, join condition and match clauses, and ClickHouse has no upsert
// statement at all -- its ReplacingMergeTree is a table engine, deduplicating
// in the background rather than at insert time. Both are refused by name.
type OnConflict struct {
	// Columns is the conflict target: the columns whose unique index the
	// insert watches. Empty means "any unique key", which every supported
	// engine can express.
	Columns []string
	// DoNothing discards a colliding row. It is mutually exclusive with Update.
	DoNothing bool
	// Update lists the columns to overwrite from the row that was proposed.
	// Empty with DoNothing false is an error rather than a silent no-op: a
	// clause that updates nothing is either DoNothing or a mistake.
	Update []string
}

// UpdateStatement is an UPDATE … SET … over a single table, with an optional
// WHERE clause and RETURNING projection.
//
// SET values are bound before WHERE values, matching left-to-right emission
// order, so placeholder numbering is deterministic. An UPDATE with no WHERE
// clause rewrites every row; because that is rarely intended, the renderer
// rejects it unless Unconditional is set, turning an accidental whole-table
// update into a render-time error rather than silent data loss.
type UpdateStatement struct {
	// Schema optionally qualifies Table. Each identifier is quoted separately.
	Schema string
	// Table is the target table, rendered as a quoted identifier. Required.
	Table string
	// Set is the list of column assignments. Required and non-empty; the renderer
	// rejects an empty SET.
	Set []Assignment
	// Where is the optional filter expression tree; nil means no WHERE clause. A
	// nil Where is allowed only together with Unconditional.
	Where Expression
	// Unconditional opts in to a whole-table UPDATE when Where is nil. It is the
	// explicit acknowledgment that every row is to be updated; without it, a nil
	// Where is an error. It has no effect when Where is set.
	Unconditional bool
	// Returning is the optional RETURNING projection. See InsertStatement.Returning
	// for the dialect support rules.
	Returning []ColumnRef
}

// DeleteStatement is a DELETE FROM … over a single table, with an optional WHERE
// clause and RETURNING projection.
//
// Like UpdateStatement, a DELETE with no WHERE clause removes every row, so the
// renderer rejects it unless Unconditional is set.
type DeleteStatement struct {
	// Schema optionally qualifies Table. Each identifier is quoted separately.
	Schema string
	// Table is the target table, rendered as a quoted identifier. Required.
	Table string
	// Where is the optional filter expression tree; nil means no WHERE clause. A
	// nil Where is allowed only together with Unconditional.
	Where Expression
	// Unconditional opts in to a whole-table DELETE when Where is nil, exactly as
	// on UpdateStatement.
	Unconditional bool
	// Returning is the optional RETURNING projection. See InsertStatement.Returning
	// for the dialect support rules.
	Returning []ColumnRef
}
