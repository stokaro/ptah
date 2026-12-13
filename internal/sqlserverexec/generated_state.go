package sqlserverexec

import (
	"strings"

	"ptah.run/internal/lexer"
)

// GeneratedState enables or disables, in place, a CHECK or a foreign key the
// server named, found by its definition when the statement runs.
//
// The name the server gave such a constraint belongs to the database it was
// read from. Another database holding the same constraint gave it another
// name, so a statement that names it fails there with error 4917, and a
// constraint added back under the name holds a name in the server's pattern
// recorded as its author's choice, which a later lookup of server-named
// constraints does not find. So a migration adds such a constraint back
// unnamed, and [GeneratedState.Statement] looks the name up.
type GeneratedState struct {
	// Table is the parts of the table's name, without quotes.
	Table []string
	// Definition is a CHECK's definition as sys.check_constraints holds it,
	// such as ([n]>(0)), compared under a binary collation as
	// [GeneratedDrop.Definition] is. It is empty for a foreign key.
	Definition string
	// Columns are a foreign key's columns in constraint order, and Referenced
	// the parts of the name of the table it references, without quotes. They
	// are empty for a CHECK.
	Columns    []string
	Referenced []string
	// Enable enables the constraint and checks every row the table holds
	// against it, WITH CHECK CHECK CONSTRAINT. Otherwise the statement
	// disables it, NOCHECK CONSTRAINT.
	Enable bool
	// Added reports a constraint the statement before adds unnamed WITH
	// NOCHECK, which leaves it enabled and not trusted, so the lookup takes a
	// constraint in that state alone.
	Added bool
}

// Statement renders the statement that changes the constraint s finds: one of
// the constraints of s's table the server named, with s's definition, in a
// state the change moves it from. A disable takes an enabled one, and one
// that is not trusted as well where s.Added holds. An enable takes one that
// is disabled or not trusted.
//
// Two such constraints in one state cannot be told apart, and changing either
// leaves the table in the same state, so it changes the one whose name sorts
// last. Two in different states are not the same change, and the plan does
// not say which it meant, so it raises error 50000 and changes none. Where it
// finds none it raises error 50000 too, naming the table and the definition.
// The lookup and the change share variables, so they travel as one literal
// sp_executesql runs, as [GeneratedDrop] does.
func (s GeneratedState) Statement() string {
	return "EXEC sp_executesql " + UnicodeLiteral(s.batch()) + ";"
}

// batch is the text sp_executesql runs for s.
func (s GeneratedState) batch() string {
	qualified := QuoteQualifiedName(s.Table)
	kind, alias, catalog := "CHECK constraint", "c", "sys.check_constraints"
	declare := "DECLARE @definition nvarchar(max) = " + UnicodeLiteral(s.Definition)
	match := " AND c.definition COLLATE Latin1_General_BIN2 = @definition"
	sought := "The definition it looks for is "
	if s.foreignKey() {
		kind, alias, catalog = "foreign key", "f", "sys.foreign_keys"
		declare = "DECLARE @columns nvarchar(max) = " + UnicodeLiteral(quotedList(s.Columns)) +
			", @referenced nvarchar(max) = " + UnicodeLiteral(QuoteQualifiedName(s.Referenced))
		match = " AND f.referenced_object_id = OBJECT_ID(@referenced)" +
			" AND (SELECT STRING_AGG(QUOTENAME(COL_NAME(k.parent_object_id, k.parent_column_id)), N',')" +
			" WITHIN GROUP (ORDER BY k.constraint_column_id) FROM sys.foreign_key_columns AS k" +
			" WHERE k.constraint_object_id = f.object_id) = @columns"
		sought = "The columns it looks for are "
	}
	state, wanted, change := s.lookupState(alias)
	described := "the migration expects a " + kind + " on table " + qualified + " named by the server " + wanted +
		" and finds none; it changes none. " + sought
	twins := "the migration finds " + kind + "s on table " + qualified +
		" named by the server with one definition in different states, and cannot tell which it means; it changes none. " + sought
	value := "@definition"
	if s.foreignKey() {
		value = "@columns"
	}
	return declare + ", @name sysname, @states int;" +
		" SELECT @name = MAX(" + alias + ".name)," +
		" @states = COUNT(DISTINCT CAST(" + alias + ".is_disabled AS int) * 2 + CAST(" + alias + ".is_not_trusted AS int))" +
		" FROM " + catalog + " AS " + alias +
		" WHERE " + alias + ".parent_object_id = OBJECT_ID(" + UnicodeLiteral(qualified) + ")" +
		" AND " + alias + ".is_system_named = 1" + match + state + ";" +
		" IF @name IS NULL BEGIN" +
		" DECLARE @missing nvarchar(2048) = LEFT(CONCAT(" + UnicodeLiteral(described) + ", " + value + "), 2048);" +
		" THROW 50000, @missing, 1; END;" +
		" IF @states > 1 BEGIN" +
		" DECLARE @ambiguous nvarchar(2048) = LEFT(CONCAT(" + UnicodeLiteral(twins) + ", " + value + "), 2048);" +
		" THROW 50000, @ambiguous, 1; END;" +
		" DECLARE @change nvarchar(max) = " + UnicodeLiteral("ALTER TABLE "+qualified+" "+change+" ") + " + QUOTENAME(@name);" +
		" EXEC (@change);"
}

// lookupState is the condition the lookup puts on the state of the
// constraint it finds, how the error message describes that state, and the
// clause that changes it.
func (s GeneratedState) lookupState(alias string) (condition, described, change string) {
	switch {
	case s.Enable:
		return " AND (" + alias + ".is_disabled = 1 OR " + alias + ".is_not_trusted = 1)",
			"disabled or not trusted", "WITH CHECK CHECK CONSTRAINT"
	case s.Added:
		return " AND " + alias + ".is_disabled = 0 AND " + alias + ".is_not_trusted = 1",
			"with is_disabled 0 and is_not_trusted 1, as the statement before it adds one,", "NOCHECK CONSTRAINT"
	default:
		return " AND " + alias + ".is_disabled = 0", "enabled", "NOCHECK CONSTRAINT"
	}
}

// foreignKey reports that s finds a foreign key rather than a CHECK.
func (s GeneratedState) foreignKey() bool {
	return len(s.Columns) > 0
}

// quotedList is names, each in brackets, joined by commas, as the lookup of a
// foreign key aggregates its columns.
func quotedList(names []string) string {
	quoted := make([]string, 0, len(names))
	for _, name := range names {
		quoted = append(quoted, QuoteName(name))
	}
	return strings.Join(quoted, ",")
}

// parseQuotedList reads text, names in brackets joined by commas, back into
// the names.
func parseQuotedList(text string) ([]string, bool) {
	var names []string
	for {
		part, rest, ok := readNamePart(text)
		if !ok || !strings.HasPrefix(text, "[") {
			return nil, false
		}
		names = append(names, part)
		if rest == "" {
			return names, true
		}
		if !strings.HasPrefix(rest, ",") {
			return nil, false
		}
		text = rest[1:]
	}
}

// ReadGeneratedState reads stmt back into the change it makes, when stmt is
// the statement [GeneratedState.Statement] writes. As [ReadGeneratedDrop]
// does, it renders the values it reads again and compares the two
// statements, so a statement that differs in any byte of the batch reads as
// false.
func ReadGeneratedState(stmt string) (GeneratedState, bool) {
	read := tokens(stmt)
	if len(read) != 4 || read[0].Value != "EXEC" || read[0].Type != lexer.TokenIdentifier ||
		read[1].Value != "sp_executesql" || read[1].Type != lexer.TokenIdentifier {
		return GeneratedState{}, false
	}
	batch, _, ok := unicodeLiteralAt(read, 2)
	if !ok {
		return GeneratedState{}, false
	}
	inner := tokens(batch)
	table, ok := literalArgument(inner, "OBJECT_ID", 0)
	if !ok {
		return GeneratedState{}, false
	}
	parts, ok := parseQualifiedName(table)
	if !ok {
		return GeneratedState{}, false
	}
	state := GeneratedState{Table: parts}
	if definition, ok := declaredLiteral(inner, "definition"); ok {
		state.Definition = definition
	} else {
		columns, ok := declaredLiteral(inner, "columns")
		if !ok {
			return GeneratedState{}, false
		}
		referenced, ok := declaredLiteral(inner, "referenced")
		if !ok {
			return GeneratedState{}, false
		}
		if state.Columns, ok = parseQuotedList(columns); !ok {
			return GeneratedState{}, false
		}
		if state.Referenced, ok = parseQualifiedName(referenced); !ok {
			return GeneratedState{}, false
		}
	}
	for _, shape := range []GeneratedState{{Enable: true}, {Added: true}, {}} {
		state.Enable, state.Added = shape.Enable, shape.Added
		if sameStatement(stmt, state.Statement()) {
			return state, true
		}
	}
	return GeneratedState{}, false
}
