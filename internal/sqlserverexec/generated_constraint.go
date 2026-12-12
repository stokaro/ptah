package sqlserverexec

import (
	"fmt"
	"strconv"
	"strings"

	"ptah.run/internal/lexer"
)

// GeneratedDrop is a constraint whose name the server chose, found by what
// identifies it rather than by that name: the primary key of Table, or the
// CHECK of Table whose definition is Definition.
//
// SQL Server names an unnamed constraint after its table and a hash, as
// CK__t__n__4AB81AF0, and the hash differs in every database the same table
// is created in. A migration generated against one database and dropping the
// constraint by that name fails on another with error 3728, "is not a
// constraint". So [GeneratedDrop.Statement] looks the name up when it runs.
type GeneratedDrop struct {
	// Table is the parts of the table's name, without quotes.
	Table []string
	// PrimaryKey selects the table's primary key, which a table holds one of.
	PrimaryKey bool
	// Definition is the CHECK's definition as sys.check_constraints holds
	// it, such as ([n]>(0)). The server stores one condition one way, so the
	// definition read from one database finds the CHECK in another. It is
	// compared under a binary collation: under the database's, which may
	// ignore case, ([s]='a') would match a CHECK ([s]='A') beside it.
	Definition string
	// State selects, among CHECKs of one definition, the one in the state
	// it names. A table may hold two server-named CHECKs of one definition,
	// one enabled and one disabled.
	State *ConstraintState
}

// ConstraintState is a CHECK's is_disabled and is_not_trusted.
type ConstraintState struct {
	Disabled  bool
	Untrusted bool
}

// Statement renders the statement that drops the constraint d finds. It
// counts the constraints of d's kind on the table whose name the server chose
// and that match d, and drops the one it finds by the name it reads. When
// none matches, or more than one does, it raises error 50000, which names the
// table and what it looked for, and drops nothing. The lookup and the drop
// share a variable, which does not outlive its batch, so they travel as one
// literal sp_executesql runs, as [DefaultConstraintBatch] does.
func (d GeneratedDrop) Statement() string {
	return "EXEC sp_executesql " + UnicodeLiteral(d.batch()) + ";"
}

// batch is the text sp_executesql runs for d.
func (d GeneratedDrop) batch() string {
	qualified := QuoteQualifiedName(d.Table)
	catalog, predicate, described := "sys.key_constraints", "c.type = 'PK'", "primary key"
	if !d.PrimaryKey {
		catalog = "sys.check_constraints"
		predicate = "c.definition COLLATE Latin1_General_BIN2 = " + UnicodeLiteral(d.Definition)
		described = "CHECK constraint " + d.Definition
		if d.State != nil {
			disabled, untrusted := bits[d.State.Disabled], bits[d.State.Untrusted]
			predicate += fmt.Sprintf(" AND c.is_disabled = %d AND c.is_not_trusted = %d", disabled, untrusted)
			described += fmt.Sprintf(" with is_disabled %d and is_not_trusted %d", disabled, untrusted)
		}
	}
	subject := "table " + qualified + " has "
	return "DECLARE @name sysname, @found int;" +
		" SELECT @found = COUNT(*), @name = MAX(c.name) FROM " + catalog + " AS c" +
		" WHERE c.parent_object_id = OBJECT_ID(" + UnicodeLiteral(qualified) + ")" +
		" AND c.is_system_named = 1 AND " + predicate + ";" +
		" IF @found = 0 THROW 50000, " + UnicodeLiteral(subject+"no "+described+" with a server-generated name") + ", 1;" +
		" IF @found > 1 THROW 50000, " + UnicodeLiteral(subject+"more than one "+described+
		" with a server-generated name; drop the one to remove by its name") + ", 1;" +
		" DECLARE @drop nvarchar(max) = " + UnicodeLiteral("ALTER TABLE "+qualified+" DROP CONSTRAINT ") + " + QUOTENAME(@name);" +
		" EXEC (@drop);"
}

// bits is the bit sys.check_constraints holds for a flag.
var bits = map[bool]int{false: 0, true: 1}

// ReadGeneratedDrop reads stmt back into the constraint it drops, when stmt is
// the statement [GeneratedDrop.Statement] writes. The values are read from the
// batch and rendered again, and the two statements compared token by token,
// the batch literal byte for byte, so a statement that differs in any byte of
// the batch reads as false.
func ReadGeneratedDrop(stmt string) (GeneratedDrop, bool) {
	read := tokens(stmt)
	if len(read) != 4 || read[0].Value != "EXEC" || read[0].Type != lexer.TokenIdentifier ||
		read[1].Value != "sp_executesql" || read[1].Type != lexer.TokenIdentifier {
		return GeneratedDrop{}, false
	}
	batch, _, ok := unicodeLiteralAt(read, 2)
	if !ok {
		return GeneratedDrop{}, false
	}
	inner := tokens(batch)
	table, ok := literalArgument(inner, "OBJECT_ID", 0)
	if !ok {
		return GeneratedDrop{}, false
	}
	parts, ok := parseQualifiedName(table)
	if !ok {
		return GeneratedDrop{}, false
	}
	drop := GeneratedDrop{Table: parts, PrimaryKey: !strings.Contains(batch, " FROM sys.check_constraints AS c ")}
	if !drop.PrimaryKey {
		drop.Definition, ok = literalAfter(inner, "Latin1_General_BIN2")
		if !ok {
			return GeneratedDrop{}, false
		}
		disabled, hasDisabled := bitAfter(inner, "is_disabled")
		untrusted, hasUntrusted := bitAfter(inner, "is_not_trusted")
		if hasDisabled && hasUntrusted {
			drop.State = &ConstraintState{Disabled: disabled, Untrusted: untrusted}
		}
	}
	if !sameStatement(stmt, drop.Statement()) {
		return GeneratedDrop{}, false
	}
	return drop, true
}

// literalAfter reads the N'...' literal that follows the first name = in
// tokens: the collation the definition is compared under, for a CHECK.
func literalAfter(tokens []lexer.Token, name string) (string, bool) {
	for index := 0; index+1 < len(tokens); index++ {
		if tokens[index].Value == name && tokens[index+1].MatchOperatorValue("=") {
			value, _, ok := unicodeLiteralAt(tokens, index+2)
			return value, ok
		}
	}
	return "", false
}

// bitAfter reads the 0 or 1 that follows the first name = in tokens.
func bitAfter(tokens []lexer.Token, name string) (value, ok bool) {
	for index := 0; index+2 < len(tokens); index++ {
		if tokens[index].Value == name && tokens[index+1].MatchOperatorValue("=") {
			number, err := strconv.Atoi(tokens[index+2].Value)
			return number == 1, err == nil && (number == 0 || number == 1)
		}
	}
	return false, false
}
