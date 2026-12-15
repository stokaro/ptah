package sqlserverexec

import "strings"

// SchemaVariable is the variable a [ResolvedSchemaCall] reads the table's
// schema into, and the value its call passes for the schema.
const SchemaVariable = "@ptah_schema"

// ResolvedSchemaCall is a call of a procedure that addresses a table written
// without a schema, such as sp_addextendedproperty, which takes the schema
// as a literal and so cannot leave it to the server the way a statement
// does. The batch reads the schema when it runs, from the table the name
// resolves to: OBJECT_ID resolves a one-part name in the caller's default
// schema and then in dbo, as ALTER TABLE does. So the call reaches the table
// the statements beside it reach, whichever login runs them, and a file that
// names its tables without a schema never splits across two schemas.
// Measured on SQL Server 2022 with a login whose default schema app holds a
// table u beside dbo.u: ALTER TABLE [u] and this call both reach app.u, and
// for sa both reach dbo.u.
type ResolvedSchemaCall struct {
	// Table is the table's name, one part, without quotes.
	Table string
	// Call is the EXEC statement, which passes [SchemaVariable] for the
	// schema.
	Call string
}

// Statement renders c as the renderer writes it: an sp_executesql batch that
// declares [SchemaVariable] from OBJECT_SCHEMA_NAME(OBJECT_ID(...)) and then
// runs the call. It is one statement, so a runner that sends statements one
// at a time sends the declaration and the call together.
func (c ResolvedSchemaCall) Statement() string {
	return "EXEC sp_executesql " + UnicodeLiteral(c.batch()) + ";"
}

// batch is the text sp_executesql runs: the declaration, then the call.
func (c ResolvedSchemaCall) batch() string {
	return resolvedSchemaHead + UnicodeLiteral(QuoteName(c.Table)) + resolvedSchemaTail + c.Call
}

const (
	resolvedSchemaHead = "DECLARE " + SchemaVariable + " sysname = OBJECT_SCHEMA_NAME(OBJECT_ID("
	resolvedSchemaTail = ")); "
)

// resolvedSchemaEnd is the declaration's text after the table's literal,
// without the separator the batch puts before the call.
const resolvedSchemaEnd = "))"

// ReadResolvedSchemaCall reads stmt back into the ResolvedSchemaCall whose
// [ResolvedSchemaCall.Statement] it is. It reports false for every other
// statement, a batch that declares anything else or resolves a name of more
// than one part among them, so the call a caller judges is the one the batch
// runs.
func ReadResolvedSchemaCall(stmt string) (ResolvedSchemaCall, bool) {
	read := tokens(stmt)
	if len(read) != 4 || !strings.EqualFold(read[0].Value, "EXEC") || !strings.EqualFold(read[1].Value, "sp_executesql") {
		return ResolvedSchemaCall{}, false
	}
	batch, next, ok := unicodeLiteralAt(read, 2)
	if !ok || next != len(read) {
		return ResolvedSchemaCall{}, false
	}
	resolved, ok := ReadResolvedSchemaBatch(batch)
	if !ok || !sameStatement(stmt, resolved.Statement()) {
		return ResolvedSchemaCall{}, false
	}
	return resolved, true
}

// ReadResolvedSchemaBatch reads batch, the text sp_executesql runs in a
// [ResolvedSchemaCall.Statement], back into the call. It reports false for
// every other text. A reader that has already taken the literal apart, such
// as a SQL schema file parser, reads it here, so the shape stays declared in
// one place.
func ReadResolvedSchemaBatch(batch string) (ResolvedSchemaCall, bool) {
	rest, ok := strings.CutPrefix(batch, resolvedSchemaHead+"N'")
	if !ok {
		return ResolvedSchemaCall{}, false
	}
	quoted, rest, ok := cutQuoted(rest)
	if !ok {
		return ResolvedSchemaCall{}, false
	}
	call, ok := strings.CutPrefix(rest, resolvedSchemaTail)
	if !ok {
		return ResolvedSchemaCall{}, false
	}
	// A name of more than one part renders as its first part alone, and the
	// comparison below refuses it.
	name, ok := parseQualifiedName(quoted)
	if !ok {
		return ResolvedSchemaCall{}, false
	}
	resolved := ResolvedSchemaCall{Table: name[0], Call: call}
	if resolved.batch() != batch {
		return ResolvedSchemaCall{}, false
	}
	return resolved, true
}

// cutQuoted reads the text of a '...' literal whose opening quote text
// follows, a doubled quote read as one, and returns the text after its
// closing quote.
func cutQuoted(text string) (value, rest string, ok bool) {
	var b strings.Builder
	for i := 0; i < len(text); i++ {
		if text[i] != '\'' {
			b.WriteByte(text[i])
			continue
		}
		if i+1 < len(text) && text[i+1] == '\'' {
			b.WriteByte('\'')
			i++
			continue
		}
		return b.String(), text[i+1:], true
	}
	return "", "", false
}

// ReadSchemaDeclaration reads stmt, the first statement of a
// [ResolvedSchemaCall] batch as the server runs it, back into the table whose
// schema it reads. It reports false for any other statement. The declaration
// only reads the catalog: OBJECT_ID and OBJECT_SCHEMA_NAME are built-ins and
// run no code a user wrote.
func ReadSchemaDeclaration(stmt string) (string, bool) {
	rest, ok := strings.CutPrefix(strings.TrimSpace(stmt), resolvedSchemaHead+"N'")
	if !ok {
		return "", false
	}
	quoted, rest, ok := cutQuoted(rest)
	if !ok || strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(rest), ";")) != resolvedSchemaEnd {
		return "", false
	}
	name, ok := parseQualifiedName(quoted)
	if !ok || len(name) != 1 {
		return "", false
	}
	return name[0], true
}
