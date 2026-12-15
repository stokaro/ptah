package sqlserverexec

import "strings"

// ResolvedSchemaStatement is a statement that names a table written without
// a schema where T-SQL takes only a name of two parts, such as the table a
// schema-bound security policy's predicate binds: SQL Server refuses a
// one-part name there with Msg 4512, so the statement cannot leave the schema
// to the server the way ALTER TABLE does. The batch reads the schema when it
// runs, as a [ResolvedSchemaCall] does, and runs the statement with that
// schema in each place Parts leaves for it, so the statement reaches the
// table the statements beside it reach, whichever login runs them. Measured
// on SQL Server 2022 with a login whose default schema app holds a table t
// beside dbo.t: CREATE SECURITY POLICY ... ON t is refused, and the batch
// binds app.t, where CREATE TABLE [t] put it.
type ResolvedSchemaStatement struct {
	// Table is the name of the table whose schema the batch reads, one part,
	// without quotes.
	Table string
	// Parts is the statement split at each place the schema goes: the
	// statement the batch runs is Parts joined by the schema in brackets. It
	// holds at least two parts.
	Parts []string
}

// statementVariable is the variable the batch builds the statement in.
const statementVariable = "@ptah_statement"

// Statement renders s as the renderer writes it: a [ResolvedSchemaCall]
// whose call builds the statement with CONCAT, the schema passed through
// QUOTENAME in each place, and runs it with sp_executesql. A large-object
// argument keeps CONCAT from truncating the statement. Where the name
// resolves to no table the schema is NULL, CONCAT leaves the place empty, and
// the server refuses the statement rather than run it elsewhere.
func (s ResolvedSchemaStatement) Statement() string {
	return ResolvedSchemaCall{Table: s.Table, Call: s.call()}.Statement()
}

// With is the statement s runs where the table's schema is schema.
func (s ResolvedSchemaStatement) With(schema string) string {
	return strings.Join(s.Parts, QuoteName(schema))
}

// call builds the statement and runs it.
func (s ResolvedSchemaStatement) call() string {
	arguments := make([]string, 0, 2*len(s.Parts))
	for i, part := range s.Parts {
		if i > 0 {
			arguments = append(arguments, statementSchema)
		}
		arguments = append(arguments, UnicodeLiteral(part))
	}
	return statementHead + strings.Join(arguments, statementSeparator) + statementTail
}

const (
	statementHead      = "DECLARE " + statementVariable + " nvarchar(max) = CONCAT(CONVERT(nvarchar(max), N''), "
	statementSchema    = "QUOTENAME(" + SchemaVariable + ")"
	statementSeparator = ", "
	statementTail      = "); EXEC sp_executesql " + statementVariable + ";"
)

// ReadResolvedSchemaStatement reads stmt back into the
// ResolvedSchemaStatement whose [ResolvedSchemaStatement.Statement] it is. It
// reports false for every other statement, a [ResolvedSchemaCall] whose call
// is anything else among them, so the statement a caller judges is the one
// the batch runs.
func ReadResolvedSchemaStatement(stmt string) (ResolvedSchemaStatement, bool) {
	call, ok := ReadResolvedSchemaCall(stmt)
	if !ok {
		return ResolvedSchemaStatement{}, false
	}
	rest, ok := strings.CutPrefix(call.Call, statementHead)
	if !ok {
		return ResolvedSchemaStatement{}, false
	}
	resolved := ResolvedSchemaStatement{Table: call.Table}
	for {
		var part string
		if rest, ok = strings.CutPrefix(rest, "N'"); ok {
			part, rest, ok = cutQuoted(rest)
		}
		if !ok {
			return ResolvedSchemaStatement{}, false
		}
		resolved.Parts = append(resolved.Parts, part)
		if rest, ok = strings.CutPrefix(rest, statementSeparator+statementSchema+statementSeparator); !ok {
			break
		}
	}
	if len(resolved.Parts) < 2 || resolved.call() != call.Call {
		return ResolvedSchemaStatement{}, false
	}
	return resolved, true
}
