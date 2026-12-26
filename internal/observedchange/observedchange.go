// Package observedchange states as DDL what a statement changed in a database,
// from a read of the schema before it and one after it.
//
// Migration lint in the community Atlas binary's reading judges a DO block, a
// CALL and every other statement this way: what counts is what the dev database
// shows, whatever the text says. The DDL carries that change to the lint rules,
// which read statements.
package observedchange

import (
	"cmp"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/internal/sqlident"
)

// State is one read of a database.
type State struct {
	// Schemas are the schemas the read covers.
	Schemas []string
	// Default is the schema whose objects the read may write without one.
	Default string
	// Database is what the schemas hold.
	Database *catalog.Database
}

// SQL returns the statements that make the difference between before and after,
// where lint has a rule about it: the schemas, the tables and the columns that
// are gone, the unique indexes a table gained, and the columns that are NOT NULL
// and were not. It returns none where nothing of that differs.
//
// An object that left under one name and is there under another is gone: the
// reads do not show a rename. A table of a schema that is gone and a column of a
// table that is gone are not stated a second time. An object without a
// predecessor holds no rows, so a new table is not stated at all.
//
// The order is that of the names, so two runs give the same statements.
func SQL(dialect string, before, after State) []string {
	spell := speller{dialect: dialect, own: before.Default}
	var statements []string
	gone := make(map[string]bool)
	for _, schema := range before.Schemas {
		if !slices.Contains(after.Schemas, schema) {
			gone[schema] = true
			statements = append(statements, "DROP SCHEMA "+spell.name(schema))
		}
	}
	held := tablesOf(before)
	now := tablesOf(after)
	for _, table := range held {
		if !gone[table.schema] && find(now, table) == nil {
			statements = append(statements, "DROP TABLE "+spell.table(table))
		}
	}
	for _, table := range held {
		if current := find(now, table); current != nil {
			statements = append(statements, spell.columns(table, *current)...)
		}
	}
	return append(statements, spell.uniqueIndexes(held, before, after)...)
}

// table is a table of a [State] with the schema it is in, also where the read
// wrote none.
type table struct {
	schema, name string
	columns      []catalog.Column
}

func tablesOf(state State) []table {
	var tables []table
	for _, read := range state.Database.Tables {
		tables = append(tables, table{schema: cmp.Or(read.Schema, state.Default), name: read.Name, columns: read.Columns})
	}
	slices.SortFunc(tables, func(a, b table) int { return cmp.Or(cmp.Compare(a.schema, b.schema), cmp.Compare(a.name, b.name)) })
	return tables
}

// find is the table of tables that has the schema and the name of wanted, or
// nil.
func find(tables []table, wanted table) *table {
	i := slices.IndexFunc(tables, func(held table) bool { return held.schema == wanted.schema && held.name == wanted.name })
	if i < 0 {
		return nil
	}
	return &tables[i]
}

// speller writes the statements of one dialect. A table of own is written
// without its schema, as the community binary names it.
type speller struct {
	dialect, own string
}

func (s speller) name(name string) string { return sqlident.Quote(s.dialect, name) }

func (s speller) table(of table) string {
	if of.schema == s.own {
		return s.name(of.name)
	}
	return s.name(of.schema) + "." + s.name(of.name)
}

// columns states what the columns of held lost and gained in now.
func (s speller) columns(held, now table) []string {
	var dropped, statements []string
	for _, column := range held.columns {
		if columnOf(now, column.Name) == nil {
			dropped = append(dropped, "DROP COLUMN "+s.name(column.Name))
		}
	}
	if len(dropped) > 0 {
		statements = append(statements, "ALTER TABLE "+s.table(held)+" "+strings.Join(dropped, ", "))
	}
	for _, column := range now.columns {
		was := columnOf(held, column.Name)
		switch {
		case !notNull(column):
		case was == nil && !filled(column):
			statements = append(statements, "ALTER TABLE "+s.table(held)+" ADD COLUMN "+s.name(column.Name)+" "+typeOf(column)+" NOT NULL")
		case was != nil && !notNull(*was):
			statements = append(statements, "ALTER TABLE "+s.table(held)+" "+s.setNotNull(column))
		}
	}
	return statements
}

// setNotNull is the clause that makes column NOT NULL. An engine whose
// descriptor states what a MODIFY to NOT NULL does to a NULL takes that form.
func (s speller) setNotNull(column catalog.Column) string {
	described, _ := platform.Lookup(s.dialect)
	if described.Lint.NotNullConsequence != "" {
		return "MODIFY COLUMN " + s.name(column.Name) + " " + typeOf(column) + " NOT NULL"
	}
	return "ALTER COLUMN " + s.name(column.Name) + " SET NOT NULL"
}

// uniqueIndexes states the unique indexes after holds, and before does not, on
// the tables of held. The index of a primary key is the key's own.
func (s speller) uniqueIndexes(held []table, before, after State) []string {
	var statements []string
	for _, index := range after.Database.Indexes {
		of := table{schema: cmp.Or(index.Schema, after.Default), name: index.TableName}
		if !index.IsUnique || index.IsPrimary || len(index.Columns) == 0 || find(held, of) == nil || holdsIndex(before, of, index.Name) {
			continue
		}
		columns := make([]string, 0, len(index.Columns))
		for _, column := range index.Columns {
			columns = append(columns, s.name(column))
		}
		statements = append(statements, "CREATE UNIQUE INDEX "+s.name(index.Name)+" ON "+s.table(of)+" ("+strings.Join(columns, ", ")+")")
	}
	slices.Sort(statements)
	return statements
}

func holdsIndex(state State, of table, name string) bool {
	return slices.ContainsFunc(state.Database.Indexes, func(index catalog.Index) bool {
		return index.Name == name && index.TableName == of.name && cmp.Or(index.Schema, state.Default) == of.schema
	})
}

func columnOf(of table, name string) *catalog.Column {
	i := slices.IndexFunc(of.columns, func(column catalog.Column) bool { return column.Name == name })
	if i < 0 {
		return nil
	}
	return &of.columns[i]
}

func notNull(column catalog.Column) bool {
	return strings.EqualFold(strings.TrimSpace(column.IsNullable), "NO")
}

// filled reports a column whose value the server fills in for a row that is
// there already.
func filled(column catalog.Column) bool {
	return column.ColumnDefault != nil || column.GeneratedExpression != nil || column.OwnedSequence != "" ||
		column.IsAutoIncrement || column.IdentityGeneration != ""
}

func typeOf(column catalog.Column) string {
	return cmp.Or(column.ColumnType, column.FormattedType, column.DataType)
}
