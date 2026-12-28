package query

import (
	"slices"
)

// This file adds the write-side builders — INSERT, UPDATE, and DELETE — alongside
// the SELECT builder. They share the SELECT builder's conventions: each method
// mutates and returns the same builder for chaining, values passed as any are
// wrapped as bound parameters (never inlined), identifiers stay identifiers, and
// Build produces a plain statement node that RenderInsert / RenderUpdate /
// RenderDelete turns into dialect SQL plus its positional arguments. Validation
// of degenerate input (no rows, ragged rows, empty SET, a WHERE-less whole-table
// mutation) happens at render time, mirroring the SELECT builder, so Build never
// fails.

// InsertBuilder builds an *InsertStatement through a fluent, chainable API.
// Start with InsertInto. A builder is not safe for concurrent use.
type InsertBuilder struct {
	schema       string
	table        string
	columns      []string
	rows         [][]Expression
	returning    []ColumnRef
	onConflict   *OnConflict
	selectSource *SelectStatement
	upsert       bool
}

// InSchema qualifies the INSERT target with a separate schema name.
// An empty string clears the schema.
func (b *InsertBuilder) InSchema(schema string) *InsertBuilder {
	b.schema = schema
	return b
}

// InSchema qualifies the UPDATE target with a separate schema name.
// An empty string clears the schema.
func (b *UpdateBuilder) InSchema(schema string) *UpdateBuilder {
	b.schema = schema
	return b
}

// InSchema qualifies the DELETE target with a separate schema name.
// An empty string clears the schema.
func (b *DeleteBuilder) InSchema(schema string) *DeleteBuilder {
	b.schema = schema
	return b
}

// InsertInto starts an INSERT INTO the given table. Follow it with Columns to
// declare the column list and one or more Values calls to add rows.
func InsertInto(table string) *InsertBuilder {
	return &InsertBuilder{table: table}
}

// UpsertInto starts an UPSERT INTO the given table: each row is written over
// the row with the same primary key, keeping the columns the statement does
// not name, and inserted where there is none. Columns, Values, FromSelect and
// Returning work as they do for InsertInto.
//
//	query.UpsertInto("users").Columns("id", "name").Values(int64(1), "alice")
//	// UPSERT INTO `users` (`id`, `name`) VALUES ($p1, $p2)
//
// It is YDB's statement and renders on YDB only. The other dialects express an
// upsert by naming the key it watches, which the builder does not know for a
// table, so RenderInsert refuses it there and OnConflictDoUpdate is the
// spelling to use.
func UpsertInto(table string) *InsertBuilder {
	return &InsertBuilder{table: table, upsert: true}
}

// Columns declares (or extends) the inserted column list. Each name is rendered
// as a dialect-quoted identifier. Every row added with Values must supply exactly
// one value per column; a mismatch is rejected at render time.
func (b *InsertBuilder) Columns(columns ...string) *InsertBuilder {
	b.columns = append(b.columns, columns...)
	return b
}

// Values appends one row of values, each bound as a parameter. Call Values once
// per row for a multi-row INSERT; rows render in call order and their values are
// numbered left to right, row by row. Passing nil as a value binds SQL NULL.
func (b *InsertBuilder) Values(values ...any) *InsertBuilder {
	row := make([]Expression, len(values))
	for i, v := range values {
		row[i] = &BoundValue{Value: v}
	}
	b.rows = append(b.rows, row)
	return b
}

// FromSelect supplies the inserted rows from a query instead of from literal
// values.
//
//	query.InsertInto("archive").Columns("id", "name").
//	    FromSelect(query.Select("id", "name").From("users").Where(query.Lt("age", 18)))
//	// INSERT INTO "archive" ("id", "name") SELECT "id", "name" FROM "users" WHERE "age" < $1
//
// It is mutually exclusive with Values: VALUES and SELECT are alternative row
// sources in the grammar, and a statement carrying both is refused rather than
// resolved in one direction.
//
// The query must project one expression per target column, and must project
// them explicitly -- a star projection supplies whatever the source table has
// today, so a statement that matches now breaks the next time someone adds a
// column there (stokaro/ptah#941).
func (b *InsertBuilder) FromSelect(query *SelectBuilder) *InsertBuilder {
	if query == nil {
		return b
	}
	b.selectSource = query.Build()
	return b
}

// OnConflictDoNothing discards a row that collides with an existing one.
//
// The columns name the unique index the insert watches. Passing none means
// "any unique key", which every engine that has an upsert can express -- and it
// is the ONLY form MySQL and MariaDB accept, because ON DUPLICATE KEY UPDATE
// fires for every unique key on the table and has no syntax for narrowing that
// (stokaro/ptah#941).
func (b *InsertBuilder) OnConflictDoNothing(columns ...string) *InsertBuilder {
	b.onConflict = &OnConflict{Columns: slices.Clone(columns), DoNothing: true}
	return b
}

// OnConflictDoUpdate overwrites the named columns from the row that was
// proposed when an insert collides.
//
// PostgreSQL and SQLite require the conflict target for this form: without it
// the server cannot know which index's collision the update applies to, and the
// statement is a syntax error. MySQL and MariaDB accept the opposite -- no
// target at all -- so a call carrying one is refused there rather than widened
// to every unique key on the table.
func (b *InsertBuilder) OnConflictDoUpdate(columns []string, update ...string) *InsertBuilder {
	b.onConflict = &OnConflict{Columns: slices.Clone(columns), Update: slices.Clone(update)}
	return b
}

// Returning adds columns to the RETURNING clause, projecting them from the
// inserted rows. RETURNING renders only where the target has
// capability.ReturningClause: the PostgreSQL family, SQLite 3.35 and later, and
// YDB from 25.3. RenderInsert rejects a non-empty RETURNING on every other
// target rather than emit a clause the engine cannot run: MySQL and MariaDB
// have no portable RETURNING across the three write statements, YDB 25.1 and
// 25.2 fail it on an UPDATE of a table with a unique index, ClickHouse has none
// at all, SQL Server spells the idea as OUTPUT (a different clause, not
// silently mapped), and Oracle accepts RETURNING only with an INTO clause
// binding out-parameters.
func (b *InsertBuilder) Returning(columns ...string) *InsertBuilder {
	b.returning = appendReturning(b.returning, columns)
	return b
}

// Build returns the assembled *InsertStatement. Render it with
// RenderInsert.
func (b *InsertBuilder) Build() *InsertStatement {
	return &InsertStatement{
		Schema:     b.schema,
		Table:      b.table,
		Columns:    b.columns,
		Rows:       b.rows,
		Returning:  b.returning,
		OnConflict: b.onConflict,
		Select:     b.selectSource,
		Upsert:     b.upsert,
	}
}

// UpdateBuilder builds an *UpdateStatement through a fluent, chainable API.
// Start with Update. A builder is not safe for concurrent use.
type UpdateBuilder struct {
	schema        string
	table         string
	set           []Assignment
	where         Expression
	unconditional bool
	returning     []ColumnRef
}

// Update starts an UPDATE of the given table. Add assignments with Set and a
// filter with Where.
func Update(table string) *UpdateBuilder {
	return &UpdateBuilder{table: table}
}

// Set appends a "column = value" assignment, binding value as a parameter.
// Assignments render in call order, and their values are numbered before any
// WHERE value. Passing nil sets the column to SQL NULL.
func (b *UpdateBuilder) Set(column string, value any) *UpdateBuilder {
	b.set = append(b.set, Assignment{Column: column, Value: &BoundValue{Value: value}})
	return b
}

// Where sets the filter expression. Calling Where again replaces the previous
// expression; compose multiple conditions with And, Or, and Not.
func (b *UpdateBuilder) Where(expr Expression) *UpdateBuilder {
	b.where = expr
	return b
}

// Unconditional opts in to updating every row. It is required when no Where is
// set: RenderUpdate rejects a WHERE-less UPDATE unless the statement is marked
// unconditional, so a whole-table update is always deliberate. It has no effect
// when a Where is present.
func (b *UpdateBuilder) Unconditional() *UpdateBuilder {
	b.unconditional = true
	return b
}

// Returning adds columns to the RETURNING clause. See InsertBuilder.Returning for
// the dialect rules.
func (b *UpdateBuilder) Returning(columns ...string) *UpdateBuilder {
	b.returning = appendReturning(b.returning, columns)
	return b
}

// Build returns the assembled *UpdateStatement. Render it with
// RenderUpdate.
func (b *UpdateBuilder) Build() *UpdateStatement {
	return &UpdateStatement{
		Schema:        b.schema,
		Table:         b.table,
		Set:           b.set,
		Where:         b.where,
		Unconditional: b.unconditional,
		Returning:     b.returning,
	}
}

// DeleteBuilder builds a *DeleteStatement through a fluent, chainable API.
// Start with DeleteFrom. A builder is not safe for concurrent use.
type DeleteBuilder struct {
	schema        string
	table         string
	where         Expression
	unconditional bool
	returning     []ColumnRef
}

// DeleteFrom starts a DELETE FROM the given table. Add a filter with Where.
func DeleteFrom(table string) *DeleteBuilder {
	return &DeleteBuilder{table: table}
}

// Where sets the filter expression. Calling Where again replaces the previous
// expression; compose multiple conditions with And, Or, and Not.
func (b *DeleteBuilder) Where(expr Expression) *DeleteBuilder {
	b.where = expr
	return b
}

// Unconditional opts in to deleting every row. It is required when no Where is
// set, exactly as on UpdateBuilder.
func (b *DeleteBuilder) Unconditional() *DeleteBuilder {
	b.unconditional = true
	return b
}

// Returning adds columns to the RETURNING clause. See InsertBuilder.Returning for
// the dialect rules.
func (b *DeleteBuilder) Returning(columns ...string) *DeleteBuilder {
	b.returning = appendReturning(b.returning, columns)
	return b
}

// Build returns the assembled *DeleteStatement. Render it with
// RenderDelete.
func (b *DeleteBuilder) Build() *DeleteStatement {
	return &DeleteStatement{
		Schema:        b.schema,
		Table:         b.table,
		Where:         b.where,
		Unconditional: b.unconditional,
		Returning:     b.returning,
	}
}

// appendReturning appends bare column names as RETURNING projection entries. It
// backs the Returning method on all three write builders.
func appendReturning(dst []ColumnRef, columns []string) []ColumnRef {
	for _, name := range columns {
		dst = append(dst, ColumnRef{Name: name})
	}
	return dst
}
