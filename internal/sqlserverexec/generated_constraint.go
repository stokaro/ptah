package sqlserverexec

import (
	"fmt"
	"strconv"
	"strings"

	"ptah.run/internal/lexer"
)

// GeneratedDrop is a constraint whose name the server chose, found by what
// identifies it rather than by that name: the primary key of Table, the CHECK
// of Table whose definition is Definition, or the foreign key of Table on
// Columns that references Referenced.
//
// SQL Server names an unnamed constraint after its table and a hash, as
// CK__t__n__4AB81AF0, and the hash differs in every database the same table
// is created in. A migration generated against one database and dropping the
// constraint by that name fails on another with error 3728, "is not a
// constraint". So [GeneratedDrop.Statement] looks the name up when it runs.
type GeneratedDrop struct {
	// Table is the parts of the table's name, without quotes.
	Table []string
	// Name is the name the server gave the constraint in the database the
	// migration was made from. The lookup also finds a constraint of that
	// name whose name the server did not choose: a down migration, and a
	// script written from a database, add a server-named constraint back
	// under the name they read, and the server then records the name as its
	// author's. Among the constraints the lookup finds, the one of this name
	// is the one dropped. Empty finds only names the server chose.
	Name string
	// PrimaryKey selects the table's primary key, which a table holds one of.
	PrimaryKey bool
	// Unique selects the UNIQUE constraint of Table on exactly Columns, in key
	// order.
	Unique bool
	// Definition is the CHECK's definition as sys.check_constraints holds
	// it, such as ([n]>(0)). The server stores one condition one way, so the
	// definition read from one database finds the CHECK in another. It is
	// compared under a binary collation: under the database's, which may
	// ignore case, ([s]='a') would match a CHECK ([s]='A') beside it.
	Definition string
	// Columns are a foreign key's columns in constraint order, without
	// quotes, and select a foreign key rather than a CHECK. Referenced is the
	// parts of the name of the table it references, without quotes. The
	// lookup takes a foreign key of Table on exactly these columns that
	// references that table: a table may hold one key on the same columns
	// for each of two tables, as s1.u and dbo.u, and the twins a plan counts
	// for it ([GeneratedDrop.Twins]) are the server-named foreign keys on the
	// same columns to the same table.
	Columns    []string
	Referenced []string
	// State selects, among CHECKs of one definition or foreign keys on one
	// column list, the one in the state it names. A table may hold two
	// server-named CHECKs of one definition, one enabled and one disabled.
	State *ConstraintState
	// Twins is how many other constraints the lookup found in the database
	// the migration was made from, and TwinsKept how many of those the
	// migration keeps. Twins cannot be told apart, so dropping any one of
	// them is the same change, and the statement drops one only while the
	// lookup finds more than TwinsKept and at most Twins + 1. Fewer means
	// the drop would take a constraint the migration keeps; more means the
	// database holds a twin the migration did not see. Both zero expect the
	// lookup to find exactly one.
	Twins, TwinsKept int
}

// ConstraintState is a CHECK's or a foreign key's is_disabled and
// is_not_trusted.
type ConstraintState struct {
	Disabled  bool
	Untrusted bool
}

// Statement renders the statement that drops the constraint d finds. It
// counts the constraints of d's kind on the table that match d and whose
// name the server chose or is d's Name, and drops one of them by the name
// it reads, d's Name where that is among them. When the count is not the
// one d expects, it raises error 50000, which names the table, what it looked
// for and the count, and drops nothing. The lookup and the drop share
// variables, which do not outlive their batch, so they travel as one literal
// sp_executesql runs, as [DefaultConstraintBatch] does.
//
// The definition is held in a variable, read by the lookup and placed last
// in the message, which is cut at the 2048 characters THROW accepts: a
// definition can be longer than a message can.
func (d GeneratedDrop) Statement() string {
	return "EXEC sp_executesql " + UnicodeLiteral(d.batch()) + ";"
}

// batch is the text sp_executesql runs for d.
func (d GeneratedDrop) batch() string {
	qualified := QuoteQualifiedName(d.Table)
	// The recorded name is preferred through a count rather than a MAX over
	// a CASE without ELSE, whose NULLs make the server send the warning "Null
	// value is eliminated by an aggregate".
	declared, named, counted, prefer := "", "c.is_system_named = 1", "", ""
	if d.Name != "" {
		declared = "@recorded sysname = " + UnicodeLiteral(d.Name) + ", @own int, "
		named = "(c.is_system_named = 1 OR c.name = @recorded)"
		counted = ", @own = SUM(CASE WHEN c.name = @recorded THEN 1 ELSE 0 END)"
		prefer = " IF @own > 0 SET @name = @recorded;"
	}
	catalog, predicate, noun := "sys.key_constraints", "c.type = 'PK'", "primary key"
	switch {
	case d.Unique:
		declared += "@columns nvarchar(max) = " + UnicodeLiteral(quotedList(d.Columns)) + ", "
		noun = "UNIQUE constraint"
		predicate = "c.type = 'UQ' AND (SELECT STRING_AGG(QUOTENAME(COL_NAME(k.object_id, k.column_id)), N',')" +
			" WITHIN GROUP (ORDER BY k.key_ordinal) FROM sys.index_columns AS k" +
			" WHERE k.object_id = c.parent_object_id AND k.index_id = c.unique_index_id) = @columns"
	case d.foreignKey():
		declared += "@columns nvarchar(max) = " + UnicodeLiteral(quotedList(d.Columns)) +
			", @referenced nvarchar(max) = " + UnicodeLiteral(QuoteQualifiedName(d.Referenced)) + ", "
		catalog, noun = "sys.foreign_keys", "foreign key"
		predicate = "c.referenced_object_id = OBJECT_ID(@referenced)" +
			" AND (SELECT STRING_AGG(QUOTENAME(COL_NAME(k.parent_object_id, k.parent_column_id)), N',')" +
			" WITHIN GROUP (ORDER BY k.constraint_column_id) FROM sys.foreign_key_columns AS k" +
			" WHERE k.constraint_object_id = c.object_id) = @columns"
	case !d.PrimaryKey:
		declared += "@definition nvarchar(max) = " + UnicodeLiteral(d.Definition) + ", "
		catalog, predicate, noun = "sys.check_constraints", "c.definition COLLATE Latin1_General_BIN2 = @definition", "CHECK constraint"
	}
	expected := d.expected()
	if expected != "1" {
		noun += "s"
	}
	described := "the migration expects " + expected + " " + noun + " on table " + qualified + " named by the server"
	if d.Name != "" {
		described += " or named " + d.Name
	}
	if d.State != nil {
		disabled, untrusted := bits[d.State.Disabled], bits[d.State.Untrusted]
		predicate += fmt.Sprintf(" AND c.is_disabled = %d AND c.is_not_trusted = %d", disabled, untrusted)
		described += fmt.Sprintf(" with is_disabled %d and is_not_trusted %d", disabled, untrusted)
	}
	message := UnicodeLiteral(described+", and finds ") + ", @found, " + UnicodeLiteral("; it drops none")
	switch {
	case d.Unique:
		message += ", " + UnicodeLiteral(". It looks for the columns ") + ", @columns"
	case d.foreignKey():
		message = UnicodeLiteral(described+", and finds ") + ", @found, " +
			UnicodeLiteral("; it drops none. It looks for a foreign key that references ") + ", @referenced, " +
			UnicodeLiteral(" on the columns ") + ", @columns"
	case !d.PrimaryKey:
		message = UnicodeLiteral(described+", and finds ") + ", @found, " +
			UnicodeLiteral("; it drops none. The definition it looks for is ") + ", @definition"
	}
	return "DECLARE " + declared + "@found int, @name sysname;" +
		" SELECT @found = COUNT(*), @name = MAX(c.name)" + counted + " FROM " + catalog + " AS c" +
		" WHERE c.parent_object_id = OBJECT_ID(" + UnicodeLiteral(qualified) + ")" +
		" AND " + named + " AND " + predicate + ";" +
		fmt.Sprintf(" IF @found <= %d OR @found > %d BEGIN", d.TwinsKept, d.Twins+1) +
		" DECLARE @message nvarchar(2048) = LEFT(CONCAT(" + message + "), 2048);" +
		" THROW 50000, @message, 1; END;" + prefer +
		" DECLARE @drop nvarchar(max) = " + UnicodeLiteral("ALTER TABLE "+qualified+" DROP CONSTRAINT ") + " + QUOTENAME(@name);" +
		" EXEC (@drop);"
}

// foreignKey reports that d finds a foreign key.
func (d GeneratedDrop) foreignKey() bool {
	return !d.PrimaryKey && !d.Unique && len(d.Columns) > 0
}

// expected is the count of constraints the lookup of d is to find: one, or
// the range from one more than d keeps to d's twins and itself.
func (d GeneratedDrop) expected() string {
	low, high := d.TwinsKept+1, d.Twins+1
	if low >= high {
		return strconv.Itoa(high)
	}
	return fmt.Sprintf("%d to %d", low, high)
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
	foreignKey := strings.Contains(batch, " FROM sys.foreign_keys AS c ")
	unique := strings.Contains(batch, " AND c.type = 'UQ' AND ")
	drop := GeneratedDrop{Table: parts, Unique: unique,
		PrimaryKey: !foreignKey && !unique && !strings.Contains(batch, " FROM sys.check_constraints AS c ")}
	drop.Name, _ = declaredLiteral(inner, "recorded")
	kept, most, ok := expectedCounts(inner)
	if !ok {
		return GeneratedDrop{}, false
	}
	drop.TwinsKept, drop.Twins = kept, most-1
	switch {
	case foreignKey:
		drop.Columns, drop.Referenced, ok = readForeignKeyLookup(inner)
		drop.State = readConstraintState(inner)
	case unique:
		drop.Columns, ok = readColumnLookup(inner)
	case !drop.PrimaryKey:
		drop.Definition, ok = declaredLiteral(inner, "definition")
		drop.State = readConstraintState(inner)
	}
	if !ok {
		return GeneratedDrop{}, false
	}
	if !sameStatement(stmt, drop.Statement()) {
		return GeneratedDrop{}, false
	}
	return drop, true
}

// readForeignKeyLookup reads what the foreign key form of the batch whose
// tokens are inner looks a key up by: the columns @columns lists and the
// table @referenced names.
func readForeignKeyLookup(inner []lexer.Token) (columns, referenced []string, ok bool) {
	if columns, ok = readColumnLookup(inner); !ok {
		return nil, nil, false
	}
	named, found := declaredLiteral(inner, "referenced")
	if referenced, ok = parseQualifiedName(named); !found || !ok {
		return nil, nil, false
	}
	return columns, referenced, true
}

// readColumnLookup reads the columns @columns lists in the batch whose tokens are
// inner.
func readColumnLookup(inner []lexer.Token) ([]string, bool) {
	listed, found := declaredLiteral(inner, "columns")
	columns, ok := parseQuotedList(listed)
	return columns, found && ok
}

// readConstraintState reads the state the batch whose tokens are inner looks a
// constraint up by, or nil where it names none.
func readConstraintState(inner []lexer.Token) *ConstraintState {
	disabled, hasDisabled := bitAfter(inner, "is_disabled")
	untrusted, hasUntrusted := bitAfter(inner, "is_not_trusted")
	if !hasDisabled || !hasUntrusted {
		return nil
	}
	return &ConstraintState{Disabled: disabled, Untrusted: untrusted}
}

// declaredLiteral reads the N'...' literal the first DECLARE of @variable in
// tokens assigns it.
func declaredLiteral(tokens []lexer.Token, variable string) (string, bool) {
	for index := 0; index+1 < len(tokens); index++ {
		if !tokens[index].MatchOperatorValue("@") || tokens[index+1].Value != variable {
			continue
		}
		for next := index + 2; next < len(tokens); next++ {
			switch {
			case tokens[next].MatchOperatorValue("="):
				value, _, ok := unicodeLiteralAt(tokens, next+1)
				return value, ok
			case tokens[next].MatchOperatorValue(","):
				return "", false
			}
		}
		return "", false
	}
	return "", false
}

// expectedCounts reads the bounds of IF @found <= kept OR @found > most in
// tokens.
func expectedCounts(tokens []lexer.Token) (kept, most int, ok bool) {
	shape := []string{"IF", "@", "found", "<", "=", "", "OR", "@", "found", ">", ""}
	for index := 0; index+len(shape) <= len(tokens); index++ {
		if !matchesShape(tokens[index:index+len(shape)], shape) {
			continue
		}
		kept, keptErr := strconv.Atoi(tokens[index+5].Value)
		most, mostErr := strconv.Atoi(tokens[index+10].Value)
		return kept, most, keptErr == nil && mostErr == nil && kept >= 0 && most >= 1
	}
	return 0, 0, false
}

// matchesShape reports whether tokens spell shape, where an empty entry
// stands for any one token.
func matchesShape(tokens []lexer.Token, shape []string) bool {
	for index, want := range shape {
		if want != "" && tokens[index].Value != want {
			return false
		}
	}
	return true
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
