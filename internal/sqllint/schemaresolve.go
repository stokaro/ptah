package sqllint

import (
	"fmt"
	"maps"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/schemaprep"
)

const (
	// RuleIndexNamesUnknownColumn reports an index over a column the schema
	// does not declare.
	//
	// It is the first rule here that resolves a name rather than reading the
	// statement in front of it. A CREATE INDEX names a table and columns
	// declared somewhere else, so without the schema the linter could only say
	// the statement parses (stokaro/ptah#1270, criterion 7).
	RuleIndexNamesUnknownColumn = "correctness/index-on-undeclared-column"
)

// indexColumnRule reports an index naming a column its table does not have.
type indexColumnRule struct{}

func (indexColumnRule) ID() string { return RuleIndexNamesUnknownColumn }

func (indexColumnRule) CheckStatement(ctx Context, stmt ast.Node) []Finding {
	index, ok := stmt.(*ast.IndexNode)
	if !ok {
		return nil
	}
	columns, known := ctx.tableColumns(index)
	if !known {
		return nil
	}
	unknown := unknownIndexColumns(index, columns, ctx.Dialect)
	if len(unknown) == 0 {
		return nil
	}
	line, column := ctx.Source.locate(ctx.statement.offset)
	return []Finding{{
		Rule:     RuleIndexNamesUnknownColumn,
		Title:    "index names a column the schema does not declare",
		Severity: SeverityError,
		File:     ctx.Source.Name,
		Line:     line,
		Column:   column,
		Dialect:  ctx.Dialect,
		Message: fmt.Sprintf("%s indexes %s on %s, which the schema does not declare",
			indexLabel(index.Name), strings.Join(unknown, ", "), index.Table),
		Rationale: "An index over a column that does not exist fails when the statement runs, " +
			"and the schema is the only place that can say so before it does.",
	}}
}

// indexLabel names the index, or says it is unnamed rather than printing a gap.
func indexLabel(name string) string {
	if strings.TrimSpace(name) == "" {
		return "an unnamed index"
	}
	return name
}

// unknownIndexColumns returns the index's plain column references the table
// does not declare, in the order the index names them.
//
// Only plain references. An expression part -- `lower(email)` -- names no
// single column, and reporting one out of it would be a guess about SQL this
// package does not parse into an expression tree.
func unknownIndexColumns(index *ast.IndexNode, columns map[string]bool, dialect string) []string {
	unknown := make([]string, 0)
	for _, name := range indexColumnNames(index) {
		if !columns[columnKey(dialect, name)] {
			unknown = append(unknown, name)
		}
	}
	return unknown
}

// indexColumnNames reads the plain column references out of an index.
//
// Parts is preferred where it is populated: Columns duplicates it for legacy
// callers, and an expression part appears there as its whole text. Where Parts
// is empty the same filter has to be applied to Columns by shape, or
// `lower(email)` is reported as a missing column of that name -- which is the
// defect stokaro/ptah#2036 recorded for the comparator, arriving here through
// the same duplication.
func indexColumnNames(index *ast.IndexNode) []string {
	if len(index.Parts) == 0 {
		return plainNames(index.Columns)
	}
	names := make([]string, 0, len(index.Parts))
	for _, part := range index.Parts {
		if strings.TrimSpace(part.Expr) != "" {
			continue
		}
		names = append(names, part.Name)
	}
	return names
}

// plainNames keeps the entries that are a bare column reference.
//
// An expression is recognized by shape rather than parsed: this package does
// not build an expression tree, and a name carrying a parenthesis, an operator
// or a space is not one a table declares.
func plainNames(names []string) []string {
	plain := make([]string, 0, len(names))
	for _, name := range names {
		if strings.ContainsAny(name, "( )+-*/|") {
			continue
		}
		plain = append(plain, name)
	}
	return plain
}

// schemaColumns maps each declared table to the columns it declares, as a
// statement for dialect can read them ([schemaprep.ReadableColumns]).
func schemaColumns(schema *schemamodel.Database, dialect string) map[string]map[string]bool {
	byStruct := make(map[string][]schemamodel.Field, len(schema.Tables))
	for _, field := range schema.Fields {
		byStruct[field.StructName] = append(byStruct[field.StructName], field)
	}
	tables := make(map[string]map[string]bool, len(schema.Tables))
	for _, table := range schema.Tables {
		columns := make(map[string]bool, len(byStruct[table.StructName]))
		for _, column := range schemaprep.ReadableColumns(byStruct[table.StructName], dialect) {
			columns[identifier.ForDialect(dialect).ColumnIdentityKey(column)] = true
		}
		tables[identifier.ForDialect(dialect).QualifiedTableIdentityKey(table.QualifiedName())] = columns
	}
	return tables
}

// tableColumns resolves a table's columns, preferring the supplied schema and
// falling back to what the same file declares.
//
// The file first would be wrong: a schema handed in is the state the SQL will
// run against, and a CREATE TABLE earlier in the same file is a statement that
// has not run yet. Where both know the table they agree, and where they differ
// the schema is the one that decides whether the index will work.
func (c Context) tableColumns(index *ast.IndexNode) (map[string]bool, bool) {
	if c.Schema != nil {
		columns, ok := schemaColumns(c.Schema, c.Dialect)[identifier.ForDialect(c.Dialect).QualifiedTableIdentityKey(index.Table)]
		if ok {
			return columns, true
		}
	}
	columns, ok := c.fileTables.atIndex[index]
	return columns, ok
}

// An index needs the columns at its own position. The primary key warning,
// in contrast, must wait for the constraints a dump adds after CREATE TABLE.
type fileDeclarations struct {
	atIndex  map[*ast.IndexNode]map[string]bool
	keyAdded map[*ast.CreateTableNode]bool
}
type fileTable struct {
	create  *ast.CreateTableNode
	columns map[string]bool
}

func declaredTablesIn(items []sourceItem, dialect string) fileDeclarations {
	result := fileDeclarations{atIndex: make(map[*ast.IndexNode]map[string]bool), keyAdded: make(map[*ast.CreateTableNode]bool)}
	tables := make(map[string]fileTable)
	key := identifier.ForDialect(dialect).QualifiedTableIdentityKey
	for _, item := range items {
		if item.findings != nil {
			if name := unreadAlterTable(item.statement.sql, dialect); name != "" {
				delete(tables, key(name))
			}
			continue
		}
		for _, node := range item.nodes {
			switch n := node.(type) {
			case *ast.CreateTableNode:
				if _, defined := schemaext.DefiningKind(n.Facets); defined || n.SelectBody != "" {
					delete(tables, key(n.Name))
					continue
				}
				table := fileTable{create: n, columns: make(map[string]bool)}
				for _, col := range n.Columns {
					table.add(col, dialect)
				}
				tables[key(n.Name)] = table
			case *ast.DropTableNode:
				delete(tables, key(n.Name))
				for _, name := range n.Names {
					delete(tables, key(name))
				}
			case *ast.AlterTableNode:
				result.alter(tables, n, dialect)
			case *ast.IndexNode:
				if table, ok := tables[key(n.Table)]; ok {
					result.atIndex[n] = table.columns
				}
			}
		}
	}
	return result
}

func (t fileTable) add(column *ast.ColumnNode, dialect string) {
	t.columns[columnKey(dialect, column.Name)] = true
	for _, part := range schemaprep.NestedPartNames(column.Name, column.Type, dialect) {
		t.columns[columnKey(dialect, part)] = true
	}
}

func (f fileDeclarations) alter(tables map[string]fileTable, alter *ast.AlterTableNode, dialect string) {
	key := identifier.ForDialect(dialect).QualifiedTableIdentityKey
	name := key(alter.Name)
	table, ok := tables[name]
	if !ok {
		return
	}
	// Earlier indexes still point to the columns as they stood before ALTER.
	table.columns = maps.Clone(table.columns)
	for _, op := range alter.Operations {
		switch change := op.(type) {
		case *ast.AddColumnOperation:
			table.add(change.Column, dialect)
			if change.Column.Primary {
				f.keyAdded[table.create] = true
			}
		case *ast.DropColumnOperation:
			delete(table.columns, columnKey(dialect, change.ColumnName))
		case *ast.RenameColumnOperation:
			delete(table.columns, columnKey(dialect, change.OldName))
			table.columns[columnKey(dialect, change.NewName)] = true
		case *ast.RenameTableOperation:
			delete(tables, name)
			name = key(change.NewName)
		case *ast.AddConstraintOperation:
			if change.Constraint.Type == ast.PrimaryKeyConstraint {
				f.keyAdded[table.create] = true
			}
		}
	}
	tables[name] = table
}

// Read just enough of a failed ALTER to invalidate the affected table.
// Keep quoted names intact for the same identity rules as a parsed name.
func unreadAlterTable(sql, dialect string) string {
	scan := lexer.NewLexerWithOptions(sql, dialectlexer.Options(dialect))
	next := func() *lexer.Token {
		for {
			token := scan.NextToken()
			if token.Type != lexer.TokenComment && token.Type != lexer.TokenWhitespace {
				return &token
			}
		}
	}
	if !next().MatchIdentifierValue("ALTER") || !next().MatchIdentifierValue("TABLE") {
		return ""
	}
	token := next()
	if token.MatchIdentifierValue("IF") && next().MatchIdentifierValue("EXISTS") {
		token = next()
	}
	if token.MatchIdentifierValue("ONLY") {
		token = next()
	}
	var name strings.Builder
	name.WriteString(token.Value)
	for next().MatchOperatorValue(".") {
		name.WriteByte('.')
		name.WriteString(next().Value)
	}
	return name.String()
}

func columnKey(dialect, name string) string {
	semantics := identifier.ForDialect(dialect)
	if semantics.UnquotedFold == "" {
		name = strings.Trim(name, "\"[]`")
	}
	return semantics.ColumnIdentityKey(name)
}
