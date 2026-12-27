package sqlschema

import (
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/parser"
	"ptah.run/internal/sqlident"
)

const renameDirective = "atlas:renamed_from"

type renameComment struct {
	start, next int
	written     string
}

// renameComments locates directive comments and the next significant token
// after each one. The dialect lexer keeps marker text in strings out of the
// scan and prevents a directive from crossing punctuation or executable SQL.
func renameComments(text, dialect string) []renameComment {
	if !strings.Contains(text, renameDirective) {
		return nil
	}
	scan := lexer.NewLexerWithOptions(text, dialectlexer.Options(dialect))
	var comments []renameComment
	bound := 0
	for {
		token := scan.NextToken()
		switch token.Type {
		case lexer.TokenComment:
			if written, ok := renameCommentBody(token.Value); ok {
				comments = append(comments, renameComment{start: token.Start, written: written})
			}
		case lexer.TokenWhitespace:
		default:
			for ; bound < len(comments); bound++ {
				comments[bound].next = token.Start
			}
		}
		if token.Type == lexer.TokenEOF {
			return comments
		}
	}
}

func renameCommentBody(comment string) (string, bool) {
	body, ok := strings.CutPrefix(comment, "--")
	if !ok {
		return "", false
	}
	value, ok := strings.CutPrefix(strings.TrimSpace(body), renameDirective)
	if !ok || value == "" {
		return "", ok
	}
	next, _ := utf8.DecodeRuneInString(value)
	if unicode.IsSpace(next) {
		return strings.TrimSpace(value), true
	}
	// Recognize malformed syntax such as renamed_from=old, without treating
	// a different annotation name such as renamed_from_example as a hint.
	return "", next != '_' && !unicode.IsLetter(next) && !unicode.IsDigit(next)
}

type renameTarget struct {
	table  *ast.CreateTableNode
	column *ast.ColumnNode
}

type renameDeclaration struct {
	name, location string
}

func (r renameDeclaration) refuse(reason string) error {
	return fmt.Errorf("%w: %s: %s", ptaherr.ErrUnsupportedFeature, r.location, reason)
}

// readRenames binds each comment to a parsed statement or column position,
// never to a similar-looking name elsewhere in the source or model.
func readRenames(text, dialect, source string, parsed *parser.Parser, statements *ast.StatementList) (map[renameTarget]renameDeclaration, error) {
	comments := renameComments(text, dialect)
	if len(comments) == 0 {
		return nil, nil
	}
	targets := renameTargets(parsed, statements)
	declarations := make(map[renameTarget]renameDeclaration, len(comments))
	for _, comment := range comments {
		declaration := renameDeclaration{location: directiveLocation(source, text, comment.start)}
		line := strings.LastIndexByte(text[:comment.start], '\n') + 1
		if strings.TrimSpace(text[line:comment.start]) != "" {
			return nil, declaration.refuse(renameDirective + " must begin its own line")
		}
		declaration.name = renamedIdentifier(dialect, comment.written)
		if declaration.name == "" {
			return nil, declaration.refuse(renameDirective + " requires a single unqualified identifier")
		}
		target, ok := targets[comment.next]
		if !ok {
			return nil, declaration.refuse(renameDirective + " must immediately precede a CREATE TABLE or a column declaration")
		}
		if _, duplicate := declarations[target]; duplicate {
			return nil, declaration.refuse("multiple " + renameDirective + " directives for one declaration")
		}
		declarations[target] = declaration
	}
	return declarations, nil
}

func renameTargets(parsed *parser.Parser, statements *ast.StatementList) map[int]renameTarget {
	targets := make(map[int]renameTarget)
	for _, statement := range statements.Statements {
		table, ok := statement.(*ast.CreateTableNode)
		if !ok {
			continue
		}
		if start, found := parsed.StatementStart(table); found {
			targets[parsed.SourceOffset(start)] = renameTarget{table: table}
		}
		for _, column := range table.Columns {
			if start, found := parsed.ColumnStart(column); found {
				targets[parsed.SourceOffset(start)] = renameTarget{column: column}
			}
		}
	}
	return targets
}

// renamedIdentifier returns the stored identifier without SQL quote syntax.
// A dot inside a pair of quotes is part of the name, and a bare dot would
// qualify it. The comparison resolves the source in the destination's scope.
func renamedIdentifier(dialect, written string) string {
	if !isSQLIdentifierPart(written) {
		return ""
	}
	name := unquoteSQLIdentifierPart(written)
	if name == "" || strings.ContainsRune(name, 0) {
		return ""
	}
	if name != written {
		return storedIdentifier(dialect, name)
	}
	return sqlident.StoredName(dialect, identifierPart(dialect, name))
}

func (d *Document) refuseSkippedRename(statement ast.Node) error {
	if len(d.renames) == 0 {
		return nil
	}
	table, ok := statement.(*ast.CreateTableNode)
	if !ok {
		return nil
	}
	const skipped = renameDirective + " cannot be used when the guarded table declaration is skipped"
	if declaration, ok := d.renames[renameTarget{table: table}]; ok {
		return declaration.refuse(skipped)
	}
	for _, column := range table.Columns {
		if declaration, ok := d.renames[renameTarget{column: column}]; ok {
			return declaration.refuse(skipped)
		}
	}
	return nil
}

// A separate grammar returns only declarations and cannot bind SQL comments to
// the positions of their tables or columns.
func refuseRenameDirectives(text, dialect string) error {
	for _, comment := range renameComments(text, dialect) {
		declaration := renameDeclaration{location: directiveLocation("", text, comment.start)}
		return declaration.refuse(renameDirective + " is unsupported by this SQL source grammar")
	}
	return nil
}
