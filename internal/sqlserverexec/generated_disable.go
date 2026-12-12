package sqlserverexec

import "ptah.run/internal/lexer"

// GeneratedDisable disables a CHECK the statement before it added without a
// name, WITH NOCHECK, so the server named it: the CHECK of Table whose
// definition is Definition.
//
// A migration that restores a CHECK the server named and held disabled adds
// it back unnamed, as the database held it. Added under the name read from
// the database the migration was made from, it holds a name in the server's
// pattern that no other database gave it, recorded as its author's choice,
// so a later lookup of constraints the server named does not find it. The
// statement that disables it needs a name, so [GeneratedDisable.Statement]
// looks the name up when it runs.
type GeneratedDisable struct {
	// Table is the parts of the table's name, without quotes.
	Table []string
	// Definition is the CHECK's definition as sys.check_constraints holds
	// it, such as ([n]>(0)), compared under a binary collation as
	// [GeneratedDrop.Definition] is.
	Definition string
}

// Statement renders the statement that disables the CHECK d finds: one of the
// CHECKs of d's table the server named, with d's definition, enabled and not
// trusted, which is the state WITH NOCHECK ADD leaves a CHECK in. Two such
// CHECKs cannot be told apart, and disabling either leaves the table in the
// same state, so it disables the one whose name sorts last. Where it finds
// none it raises error 50000, which names the table and the definition, and
// disables nothing. The lookup and the disable share variables, so they
// travel as one literal sp_executesql runs, as [GeneratedDrop] does.
func (d GeneratedDisable) Statement() string {
	return "EXEC sp_executesql " + UnicodeLiteral(d.batch()) + ";"
}

// batch is the text sp_executesql runs for d.
func (d GeneratedDisable) batch() string {
	qualified := QuoteQualifiedName(d.Table)
	described := "the migration expects a CHECK constraint on table " + qualified +
		" named by the server with is_disabled 0 and is_not_trusted 1, as the statement before it adds one, and finds none;" +
		" it disables none. The definition it looks for is "
	return "DECLARE @definition nvarchar(max) = " + UnicodeLiteral(d.Definition) + ", @name sysname;" +
		" SELECT @name = MAX(c.name) FROM sys.check_constraints AS c" +
		" WHERE c.parent_object_id = OBJECT_ID(" + UnicodeLiteral(qualified) + ")" +
		" AND c.is_system_named = 1 AND c.definition COLLATE Latin1_General_BIN2 = @definition" +
		" AND c.is_disabled = 0 AND c.is_not_trusted = 1;" +
		" IF @name IS NULL BEGIN" +
		" DECLARE @message nvarchar(2048) = LEFT(CONCAT(" + UnicodeLiteral(described) + ", @definition), 2048);" +
		" THROW 50000, @message, 1; END;" +
		" DECLARE @disable nvarchar(max) = " + UnicodeLiteral("ALTER TABLE "+qualified+" NOCHECK CONSTRAINT ") + " + QUOTENAME(@name);" +
		" EXEC (@disable);"
}

// ReadGeneratedDisable reads stmt back into the CHECK it disables, when stmt
// is the statement [GeneratedDisable.Statement] writes. As
// [ReadGeneratedDrop] does, it renders the values it reads again and
// compares the two statements, so a statement that differs in any byte of
// the batch reads as false.
func ReadGeneratedDisable(stmt string) (GeneratedDisable, bool) {
	read := tokens(stmt)
	if len(read) != 4 || read[0].Value != "EXEC" || read[0].Type != lexer.TokenIdentifier ||
		read[1].Value != "sp_executesql" || read[1].Type != lexer.TokenIdentifier {
		return GeneratedDisable{}, false
	}
	batch, _, ok := unicodeLiteralAt(read, 2)
	if !ok {
		return GeneratedDisable{}, false
	}
	inner := tokens(batch)
	table, ok := literalArgument(inner, "OBJECT_ID", 0)
	if !ok {
		return GeneratedDisable{}, false
	}
	parts, ok := parseQualifiedName(table)
	if !ok {
		return GeneratedDisable{}, false
	}
	definition, ok := declaredLiteral(inner, "definition")
	if !ok {
		return GeneratedDisable{}, false
	}
	disable := GeneratedDisable{Table: parts, Definition: definition}
	if !sameStatement(stmt, disable.Statement()) {
		return GeneratedDisable{}, false
	}
	return disable, true
}
