package sqlserverreplay

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/devclean/replay"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlserverbatch"
	"ptah.run/internal/sqlserverexec"
)

// renameShape is the name sp_rename may be given for a type the guard
// accepts.
type renameShape struct {
	// reach is the longest name. One part more can name a database: sp_rename
	// refuses a database other than the one it runs in (Msg 15333), but the
	// guard refuses such a name before the server reads it, the dev database's
	// own name too, since the renderer never writes one. Measured on SQL
	// Server 2022 and 2025.
	reach int
	// ofTable is true where the last part names a column or an index of the
	// table before it, rather than the object itself.
	ofTable bool
}

// renameShapes holds the types the guard accepts. DATABASE renames a whole
// database, any database on the server; USERDATATYPE and STATISTICS rename an
// item of the dev database, and are refused because the renderer never writes
// them.
var renameShapes = map[sqlserverexec.RenameType]renameShape{
	sqlserverexec.RenameUntyped: {reach: 2},
	sqlserverexec.RenameObject:  {reach: 2},
	sqlserverexec.RenameColumn:  {reach: 3, ofTable: true},
	sqlserverexec.RenameIndex:   {reach: 3, ofTable: true},
}

// defaultTableReach is the longest name of the table whose default a default
// batch drops or replaces.
const defaultTableReach = 2

// validateWrittenStatement answers a statement the SQL Server
// renderer writes where T-SQL has no DDL for the change: an sp_rename call,
// the batches that drop or replace a column's default, whose name the server
// gave it, the batch that drops a primary key or CHECK the server named, the
// batch that enables or disables a CHECK or a foreign key the server named,
// the batch that sets a comment on a table written without a schema, and the
// batch that runs a statement naming such a table in two parts. Each
// is an EXEC, which [guard.validateReplayStatement]
// refuses because it can run anything. These do only what their shape says,
// and internal/sqlserverexec, which writes the shape, reads it back, so a
// statement in any other shape is not one of them: written is false, and the
// caller judges the statement as it judges every EXEC.
//
// The bare procedure name is part of the shape. A procedure named through a
// database, as in otherdb..sp_rename or master.sys.sp_rename, runs in that
// database and renames its objects there. Measured on SQL Server 2022 and
// 2025.
func (g guard) validateWrittenStatement(stmt string, scope replay.Scope, depth int) (written bool, err error) {
	if rename, ok := sqlserverexec.ReadRename(stmt); ok {
		return true, validateSQLServerRename(rename)
	}
	if drop, ok := sqlserverexec.ReadDefaultDrop(stmt); ok {
		return true, validateSQLServerDefaultTable(drop.Table)
	}
	if drop, ok := sqlserverexec.ReadGeneratedDrop(stmt); ok {
		return true, validateSQLServerDefaultTable(drop.Table)
	}
	if state, ok := sqlserverexec.ReadGeneratedState(stmt); ok {
		if err := validateSQLServerDefaultTable(state.Table); err != nil {
			return true, err
		}
		if len(state.Referenced) > 0 {
			return true, validateSQLServerDefaultTable(state.Referenced)
		}
		return true, nil
	}
	if replace, ok := sqlserverexec.ReadDefaultReplace(stmt); ok {
		return true, g.validateDefaultReplace(replace, scope)
	}
	if resolved, ok := sqlserverexec.ReadResolvedSchemaStatement(stmt); ok {
		return true, g.validateResolvedSchemaStatement(resolved, scope, depth)
	}
	if call, ok := sqlserverexec.ReadResolvedSchemaCall(stmt); ok {
		return true, validateResolvedSchemaCall(call, depth)
	}
	return false, nil
}

// resolvedSchemaJudged is the schema the guard puts in the places of a
// [sqlserverexec.ResolvedSchemaStatement] to judge the statement it runs. The
// batch reads a schema of the dev database, and a name of two parts is
// confined to the database whichever schema it names.
const resolvedSchemaJudged = "dbo"

// validateResolvedSchemaStatement admits one security policy statement,
// with the dynamic schema only in a two-part name. Checking a stand-in schema
// is sound only when each substituted value is a whole identifier.
func (g guard) validateResolvedSchemaStatement(resolved sqlserverexec.ResolvedSchemaStatement, scope replay.Scope, depth int) error {
	const operation = "EXEC/EXECUTE sublanguage"
	if depth >= maxDynamicDepth {
		return replay.Refuse(platform.SQLServer, operation)
	}
	if err := validateSQLServerDefaultTable([]string{resolved.Table}); err != nil {
		return err
	}
	body := resolved.With(resolvedSchemaJudged)
	statements, err := sqlserverbatch.Read(body)
	if err != nil || len(statements) != 1 || statements[0].Kind != sqlserverbatch.Simple || statements[0].SQL != body {
		return replay.Refuse(platform.SQLServer, operation)
	}
	tokens, err := sqlServerTokens(body)
	if err != nil {
		return err
	}
	if !sqlServerKeywordSequenceAt(tokens, 1, "SECURITY", "POLICY") ||
		!slices.Contains([]string{"CREATE", "ALTER", "DROP"}, replay.NormalizedIdentifier(tokens[0])) ||
		!resolvedPolicyNames(tokens, resolved) {
		return replay.Refuse(platform.SQLServer, operation)
	}
	return g.validateReplayStatement(tokens, scope)
}

// resolvedPolicyNames checks the token boundaries of each schema slot. A
// table slot must name the same table the batch resolved.
func resolvedPolicyNames(tokens []lexer.Token, resolved sqlserverexec.ResolvedSchemaStatement) bool {
	schema := sqlserverexec.QuoteName(resolvedSchemaJudged)
	table := sqlserverexec.QuoteName(resolved.Table)
	offset := 0
	for _, part := range resolved.Parts[:len(resolved.Parts)-1] {
		offset += len(part)
		index := slices.IndexFunc(tokens, func(token lexer.Token) bool { return token.Start == offset })
		if index < 3 || index+2 >= len(tokens) || tokens[index].Value != schema ||
			!tokens[index+1].MatchOperatorValue(".") || index+3 < len(tokens) && tokens[index+3].MatchOperatorValue(".") {
			return false
		}
		if index == 3 {
			if !strings.HasPrefix(tokens[index+2].Value, "[") {
				return false
			}
		} else if !tokens[index-1].MatchIdentifierValue("ON") || tokens[index+2].Value != table {
			return false
		}
		offset += len(schema)
	}
	return true
}

// validateResolvedSchemaCall refuses the batch that sets a comment on a table
// written without a schema unless its call sets, changes or drops an extended
// property the cleanup takes back, on a table inside the dev database. The
// declaration before the call reads the catalog and nothing else.
func validateResolvedSchemaCall(call sqlserverexec.ResolvedSchemaCall, depth int) error {
	if _, ok := sqlserverexec.ReadResolvedTableComment(call); !ok || depth >= maxDynamicDepth {
		return replay.Refuse(platform.SQLServer, "EXEC/EXECUTE sublanguage")
	}
	return validateSQLServerDefaultTable([]string{call.Table})
}

// validateSQLServerRename refuses an sp_rename whose type the guard does not
// accept, whose name is longer than that type's reach, or which names a
// temporary table, or renames a table to one.
func validateSQLServerRename(rename sqlserverexec.Rename) error {
	shape, accepted := renameShapes[rename.Type]
	if !accepted {
		return replay.Refuse(platform.SQLServer, "sp_rename @objtype "+string(rename.Type))
	}
	objects := rename.Name
	if shape.ofTable && len(objects) > 0 {
		objects = objects[:len(objects)-1]
	}
	if temporaryName(objects) || !shape.ofTable && temporaryName([]string{rename.NewName}) {
		return replay.Refuse(platform.SQLServer, "temporary object")
	}
	return validateSQLServerConfinedName(rename.Name, shape.reach)
}

// validateSQLServerDefaultTable refuses a default batch, or the batch that
// drops or disables a constraint the server named, on a table outside the dev
// database.
func validateSQLServerDefaultTable(table []string) error {
	if temporaryName(table) {
		return replay.Refuse(platform.SQLServer, "temporary object")
	}
	return validateSQLServerConfinedName(table, defaultTableReach)
}

// validateDefaultReplace refuses the batch that replaces a default
// on a table outside the dev database, or whose new default is not one
// expression. The batch then runs one ALTER TABLE ... ADD DEFAULT ... FOR,
// which is judged as the same statement written on its own in a migration.
//
// T-SQL needs no separator between statements, so the text between ADD
// DEFAULT and the FOR that ends the batch could end the ALTER TABLE and start
// another statement. It cannot do so without a FOR of its own, outside
// parentheses: ALTER TABLE ... ADD DEFAULT is incomplete without one, and the
// server compiles the whole batch before it runs any of it, so a batch that
// does not parse runs nothing. NEXT VALUE FOR, which reads a sequence, is the
// one FOR an expression holds. internal/sqlserverbatch reads the ALTER TABLE
// too, and it has to be one statement there as well.
func (g guard) validateDefaultReplace(replace sqlserverexec.DefaultReplace, scope replay.Scope) error {
	if err := validateSQLServerDefaultTable(replace.Table); err != nil {
		return err
	}
	add := sqlserverexec.AddDefault(replace.Table, replace.Column, replace.Name, replace.Expression)
	statements, err := sqlserverbatch.Read(add)
	if !oneSQLServerExpression(replace.Expression) || err != nil || len(statements) != 1 ||
		statements[0].Kind != sqlserverbatch.Simple || statements[0].SQL != add {
		return replay.Refuse(platform.SQLServer, fmt.Sprintf("default expression %q", replace.Expression))
	}
	tokens, err := sqlServerTokens(add)
	if err != nil {
		return unreadableRefusal(err)
	}
	return g.validateReplayStatement(tokens, scope)
}

// oneSQLServerExpression reports whether text is one expression to the end of
// an ADD DEFAULT: no semicolon, parentheses that close in order, and no FOR
// outside them but the one NEXT VALUE FOR writes.
func oneSQLServerExpression(text string) bool {
	lex := lexer.NewLexerWithOptions(text, lexerOptions())
	var tokens []lexer.Token
	for token := lex.NextToken(); token.Type != lexer.TokenEOF; token = lex.NextToken() {
		switch token.Type {
		case lexer.TokenSemicolon:
			return false
		case lexer.TokenWhitespace, lexer.TokenComment:
			continue
		default:
			tokens = append(tokens, token)
		}
	}
	depth := 0
	for index, token := range tokens {
		switch {
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")"):
			depth--
			if depth < 0 {
				return false
			}
		case depth == 0 && replay.NormalizedIdentifier(token) == "FOR" && !nextValueFor(tokens, index):
			return false
		}
	}
	return depth == 0
}

// nextValueFor reports whether the FOR at index of tokens ends NEXT VALUE FOR.
func nextValueFor(tokens []lexer.Token, index int) bool {
	return index >= 2 && replay.NormalizedIdentifier(tokens[index-2]) == "NEXT" &&
		replay.NormalizedIdentifier(tokens[index-1]) == "VALUE"
}

// temporaryName reports a part that starts with #, which names a temporary
// object in tempdb whatever schema is written in front of it. A column or an
// index may have such a name, so the caller passes only the parts that name a
// table or its schema.
func temporaryName(parts []string) bool {
	return slices.ContainsFunc(parts, func(part string) bool { return strings.HasPrefix(part, "#") })
}

// validateSQLServerConfinedName refuses a name of more than reach parts, the
// first of which can name another database.
func validateSQLServerConfinedName(name []string, reach int) error {
	if len(name) <= reach {
		return nil
	}
	return replay.Refuse(platform.SQLServer, fmt.Sprintf("cross-database target %q", strings.Join(name, ".")))
}
