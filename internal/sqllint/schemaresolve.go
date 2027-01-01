package sqllint

import (
	"fmt"
	"maps"
	"slices"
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

// schemaColumns maps each table of schema, which may be nil, to the columns it
// declares, as a statement for dialect can read them
// ([schemaprep.ReadableColumns]). A table whose columns come from somewhere
// else, such as a partition, or that states none is left out: its declaration
// cannot establish that a column is missing.
func schemaColumns(schema *schemamodel.Database, dialect string) map[string]map[string]bool {
	if schema == nil {
		return nil
	}
	byStruct := make(map[string][]schemamodel.Field, len(schema.Tables))
	for _, field := range schema.Fields {
		byStruct[field.StructName] = append(byStruct[field.StructName], field)
	}
	tables := make(map[string]map[string]bool, len(schema.Tables))
	for _, table := range schema.Tables {
		if _, defined := schemaext.DefiningKind(table.Facets); defined || len(byStruct[table.StructName]) == 0 {
			continue
		}
		columns := make(map[string]bool, len(byStruct[table.StructName]))
		for _, column := range schemaprep.ReadableColumns(byStruct[table.StructName], dialect) {
			columns[identifier.ForDialect(dialect).ColumnIdentityKey(column)] = true
		}
		tables[identifier.ForDialect(dialect).QualifiedTableIdentityKey(table.QualifiedName())] = columns
	}
	return tables
}

// tableColumns resolves the columns of an index's table, and reports false when
// neither the supplied schema nor the file establishes them.
func (c Context) tableColumns(index *ast.IndexNode) (map[string]bool, bool) {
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
	// create is nil for a table only the supplied schema states.
	create  *ast.CreateTableNode
	columns map[string]bool
	// doubted reports that a statement nothing read can have dropped or renamed
	// the table since.
	doubted bool
}

// declaredTablesIn follows the tables through the file, from those schema
// declares. Where the schema and a CREATE TABLE of the file state one table, the
// schema decides its columns: it is the schema the index has to fit. That holds
// while the table of the schema stands. Once the file drops or renames it, or
// holds a statement nothing read that can do either, the CREATE TABLE states a
// table of its own. A later ALTER TABLE changes the columns in every case.
func declaredTablesIn(items []sourceItem, dialect string, schema *schemamodel.Database) fileDeclarations {
	result := fileDeclarations{atIndex: make(map[*ast.IndexNode]map[string]bool), keyAdded: make(map[*ast.CreateTableNode]bool)}
	declared := schemaColumns(schema, dialect)
	tables := make(map[string]fileTable, len(declared))
	for name, columns := range declared {
		tables[name] = fileTable{columns: columns}
	}
	key := identifier.ForDialect(dialect).QualifiedTableIdentityKey
	for _, item := range items {
		if item.unread(dialect) {
			doubtTables(tables, item, dialect)
		}
		if item.findings != nil {
			continue
		}
		for _, node := range item.nodes {
			switch n := node.(type) {
			case *ast.CreateTableNode:
				if standing, ok := tables[key(n.Name)]; ok && standing.create == nil && !standing.doubted {
					tables[key(n.Name)] = fileTable{create: n, columns: standing.columns}
					continue
				}
				table, known := createdTable(n, dialect)
				if !known {
					delete(tables, key(n.Name))
					continue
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

// doubtTables records what a statement nothing read can have done to the tables.
func doubtTables(tables map[string]fileTable, item sourceItem, dialect string) {
	if canReplaceTables(item.statement.sql, dialect) {
		for name, table := range tables {
			table.doubted = true
			tables[name] = table
		}
	}
	if item.findings == nil {
		return
	}
	// A refused CREATE TABLE leaves a table that stands as it is: the server
	// refuses it too, or IF NOT EXISTS does nothing.
	name, creates := unreadTable(item.statement.sql, dialect)
	name = identifier.ForDialect(dialect).QualifiedTableIdentityKey(name)
	if !creates || tables[name].doubted {
		delete(tables, name)
	}
}

// unread reports a statement no rule read: one the parser refused or stepped
// over, and one whose body is SQL of its own, such as a DO block.
func (item sourceItem) unread(dialect string) bool {
	if item.findings != nil || len(nodelessStatement(item)) > 0 {
		return true
	}
	ctx := Context{Dialect: dialect, statement: item.statement}
	return slices.ContainsFunc(item.nodes, func(node ast.Node) bool {
		return len((unsupportedRoutineRule{}).CheckStatement(ctx, node)) > 0
	})
}

// canReplaceTables reports whether running a statement nothing read can drop or
// rename a table. It goes by the opening word: a call or a block of code can, and
// a TRUNCATE, a LOCK TABLE or the definition of a routine cannot. A block the
// server runs as written counts when it holds such a word itself.
func canReplaceTables(sql, dialect string) bool {
	// The second word is empty where a statement has one alone, as DO has before
	// a quoted body.
	words := append(identifierWords(sql, dialect), "", "")
	switch object := words[1]; words[0] {
	case "CALL", "DETACH", "DO", "EXCHANGE", "EXEC", "EXECUTE", "RENAME", "SOURCE":
		return true
	case "DROP":
		return slices.Contains([]string{"DATABASE", "OWNED", "SCHEMA", "TABLE", "USER"}, object)
	case "ALTER":
		return object != "TABLE" && slices.Contains(words, "RENAME")
	case "BEGIN", "DECLARE", "IF", "WHILE":
		return slices.ContainsFunc(words, func(word string) bool {
			return slices.Contains([]string{"CALL", "DROP", "EXEC", "EXECUTE", "RENAME"}, word)
		})
	default:
		return false
	}
}

// identifierWords lists the words of a statement in upper case, without what its
// comments and strings hold.
func identifierWords(sql, dialect string) []string {
	scan := lexer.NewLexerWithOptions(sql, dialectlexer.Options(dialect))
	var words []string
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		if token.Type == lexer.TokenIdentifier {
			words = append(words, strings.ToUpper(token.Value))
		}
	}
	return words
}

// createdTable is the table a CREATE TABLE states, and false for one whose
// columns come from somewhere else: a partition, or a table filled by a query.
func createdTable(create *ast.CreateTableNode, dialect string) (fileTable, bool) {
	if _, defined := schemaext.DefiningKind(create.Facets); defined || create.SelectBody != "" {
		return fileTable{}, false
	}
	table := fileTable{create: create, columns: make(map[string]bool)}
	for _, column := range create.Columns {
		table.add(column, dialect)
	}
	return table, true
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

// unreadTable is the table an ALTER, CREATE, CREATE OR REPLACE or DROP TABLE
// names, read from a statement the parser refused. It reads just enough to
// invalidate the table, and keeps quoted names intact for the same identity rules
// as a parsed name. Any other statement answers "". creates reports a CREATE
// TABLE, which changes nothing about a table that exists.
func unreadTable(sql, dialect string) (name string, creates bool) {
	scan := lexer.NewLexerWithOptions(sql, dialectlexer.Options(dialect))
	next := func() *lexer.Token {
		for {
			token := scan.NextToken()
			if token.Type != lexer.TokenComment && token.Type != lexer.TokenWhitespace {
				return &token
			}
		}
	}
	verb, token := next(), next()
	creates = verb.MatchIdentifierValue("CREATE") && token.MatchIdentifierValue("TABLE")
	if verb.MatchIdentifierValue("CREATE") && token.MatchIdentifierValue("OR") && next().MatchIdentifierValue("REPLACE") {
		token = next()
	}
	known := slices.ContainsFunc([]string{"ALTER", "CREATE", "DROP"}, verb.MatchIdentifierValue)
	if !known || !token.MatchIdentifierValue("TABLE") {
		return "", false
	}
	token = next()
	if token.MatchIdentifierValue("IF") {
		for token.MatchIdentifierValue("IF") || token.MatchIdentifierValue("NOT") || token.MatchIdentifierValue("EXISTS") {
			token = next()
		}
	}
	if token.MatchIdentifierValue("ONLY") {
		token = next()
	}
	var written strings.Builder
	written.WriteString(token.Value)
	for next().MatchOperatorValue(".") {
		written.WriteByte('.')
		written.WriteString(next().Value)
	}
	return written.String(), creates
}

func columnKey(dialect, name string) string {
	semantics := identifier.ForDialect(dialect)
	if semantics.UnquotedFold == "" {
		name = strings.Trim(name, "\"[]`")
	}
	return semantics.ColumnIdentityKey(name)
}
