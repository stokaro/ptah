package parser

import (
	"errors"
	"fmt"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/lexer"
)

func (p *Parser) readAlterTableIfExists() (bool, error) {
	if !p.current.MatchIdentifierValue("IF") || !p.nextIsWord("EXISTS") {
		return false, nil
	}
	if p.target.known && !p.target.grammar.AlterTableIfExists {
		return false, ptaherr.At(p.current.Start, fmt.Errorf("%w: ALTER TABLE IF EXISTS is not supported on %s", ptaherr.ErrUnsupportedFeature, p.dialect))
	}
	if err := p.expectWords("IF", "EXISTS"); err != nil {
		return false, err
	}
	p.skipWhitespace()
	return true, nil
}

// parseAlterTable parses the ALTER TABLE statement, with ALTER consumed and
// TABLE current. The table name and operations are common grammar; owners
// may claim whole statements or individual operations.
func (p *Parser) parseAlterTable() (ast.Node, error) {
	if err := p.expect(lexer.TokenIdentifier, "TABLE"); err != nil {
		return nil, err
	}

	p.skipWhitespace()

	guarded, err := p.readAlterTableIfExists()
	if err != nil {
		return nil, err
	}
	if p.current.MatchIdentifierValue("ONLY") {
		p.advance()
		p.skipWhitespace()
	}

	// Get table name
	tableName, err := p.parseFoundName("table name", pathRelation)
	if err != nil {
		return nil, err
	}

	p.skipWhitespace()
	if p.current.MatchIdentifierValue("OWNER") && p.readsOwnerTo(descriptor.OwnerKindTable) {
		role, err := p.readOwnerTo("ALTER TABLE")
		if err != nil {
			return nil, err
		}
		kind := p.pathObjects[p.pathKey(pathRelation, tableName)]
		if (kind == descriptor.OwnerKindView || kind == descriptor.OwnerKindMaterializedView) && p.managesOwner(kind) {
			return ast.NewAlterOwner(kind, tableName, role), nil
		}
		return nil, nil
	}

	alterNode := &ast.AlterTableNode{
		IfExists:   guarded,
		Name:       tableName,
		Operations: make([]ast.AlterOperation, 0),
	}

	// Parse alter operations
	for {
		p.skipWhitespace()

		if p.isAtEnd() || p.current.Type == lexer.TokenSemicolon {
			break
		}

		clause := p.current
		operations, err := p.parseAlterOperation(tableName)
		if err != nil {
			return nil, err
		}
		alterNode.Operations = append(alterNode.Operations, operations...)

		p.skipWhitespace()

		if p.target.grammar.AlterTable.AddSequence {
			next, err := p.nextAddClause(clause)
			if err != nil {
				return nil, err
			}
			if next {
				continue
			}
			break
		}
		// Check for comma (multiple operations)
		if p.current.Type == lexer.TokenOperator && p.current.Value == "," {
			p.advance()
			continue
		}

		break
	}

	return alterNode, nil
}

// nextAddClause reports whether another clause of an ALTER TABLE follows the
// one that began with clause, on an engine that writes its ADD clauses one
// after another ([descriptor.AlterTableGrammar.AddSequence]). Measured on
// Oracle Free 23.26: `ADD (i NUMBER) ADD (j NUMBER)`, `ADD m NUMBER ADD n
// NUMBER` and `ADD CONSTRAINT c4 CHECK (x > -1) ADD (r NUMBER)` run; `ADD (k
// NUMBER), ADD (l NUMBER)` answers ORA-01735, `ADD (p NUMBER) DROP COLUMN i`
// ORA-12987, `ADD (d NUMBER) DROP CONSTRAINT cu` and `DROP COLUMN w ADD (a
// NUMBER)` ORA-03048, `ADD (b NUMBER) RENAME COLUMN y TO y2` ORA-23290, and
// `ADD (f NUMBER) RENAME TO ou2` ORA-14047.
func (p *Parser) nextAddClause(clause lexer.Token) (bool, error) {
	switch {
	case p.isAtEnd() || p.current.Type == lexer.TokenSemicolon:
		return false, nil
	case p.current.MatchOperatorValue(","):
		return false, ptaherr.At(p.current.Start, fmt.Errorf(
			"ALTER TABLE: %s writes its clauses one after another, and refuses a comma between them", p.dialect))
	case !clause.MatchIdentifierValue("ADD") || !p.current.MatchIdentifierValue("ADD"):
		return false, ptaherr.At(p.current.Start, fmt.Errorf(
			"ALTER TABLE: %s takes a clause after another only when both are ADD clauses, got %s after %s",
			p.dialect, strings.ToUpper(p.current.Value), strings.ToUpper(clause.Value)))
	}
	return true, nil
}

// endsAddClause reports whether the next ADD clause of an ALTER TABLE begins at
// the current word, on an engine that writes its ADD clauses one after another
// ([Parser.nextAddClause]). ADD opens no column clause, so a column definition
// ends there.
func (p *Parser) endsAddClause() bool {
	return p.target.grammar.AlterTable.AddSequence && p.current.MatchIdentifierValue("ADD")
}

// parseAlterOperation parses one comma-separated clause of an ALTER TABLE.
//
// A clause is one operation, except the one [Parser.parseAddOperation]
// describes, so the answer is a list.
func (p *Parser) parseAlterOperation(table string) ([]ast.AlterOperation, error) {
	p.skipWhitespace()
	if operation, claimed := p.claimOwnerAlterOperation(table); claimed {
		return []ast.AlterOperation{operation}, nil
	}

	if p.current.Type != lexer.TokenIdentifier {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected ALTER operation, got %s", p.current.Type))
	}

	operation := strings.ToUpper(p.current.Value)
	if p.target.grammar.Keys.Options {
		switch operation {
		case "ALGORITHM", "LOCK":
			return nil, p.onlineOption()
		case "CHANGE":
			return p.parseChangeColumn()
		}
	}
	switch operation {
	case "ADD":
		return p.parseAddOperation()
	case "DROP":
		return oneOperation(p.parseDropOperation())
	case "ALTER":
		return p.alterObjectOperation()
	case "MODIFY":
		return oneOperation(p.parseModifyOperation())
	case "RENAME":
		return oneOperation(p.parseRenameOperation())
	case "VALIDATE":
		return oneOperation(p.parseValidateConstraintOperation())
	case "NOCHECK":
		if !p.targetHas(capability.DisabledConstraints) {
			return nil, ptaherr.At(p.current.Start, fmt.Errorf("unsupported ALTER operation: %s", operation))
		}
		return oneOperation(p.parseNoCheckConstraintOperation())
	case "ENABLE":
		if !p.target.grammar.Constraints.EnableValidate {
			return nil, ptaherr.At(p.current.Start, fmt.Errorf("unsupported ALTER operation: %s", operation))
		}
		return oneOperation(p.parseEnableConstraintOperation())
	case "REPLICA":
		if _, after, _ := p.namedWords(0, 1); len(after) == 1 && strings.EqualFold(after[0], "IDENTITY") {
			return nil, p.refuseReplicaIdentity(table)
		}
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("unsupported ALTER operation: %s", operation))
	default:
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("unsupported ALTER operation: %s", operation))
	}
}

func (p *Parser) alterObjectOperation() ([]ast.AlterOperation, error) {
	if p.readsKeyOptions() && (p.nextIsWord("INDEX") || p.nextIsWord("KEY")) {
		return oneOperation(p.parseAlterIndexVisibility())
	}
	if p.nextIsWord("CONSTRAINT") {
		return oneOperation(p.parseAlterConstraintOperation())
	}
	return oneOperation(p.parseAlterColumnOperation())
}

// parseAlterConstraintOperation reads ALTER CONSTRAINT name followed by the
// deferral clauses, which PostgreSQL takes to change when a foreign key is
// checked. A dialect without deferral refuses the clauses with its own message.
func (p *Parser) parseAlterConstraintOperation() (ast.AlterOperation, error) {
	if err := p.expect(lexer.TokenIdentifier, "ALTER"); err != nil {
		return nil, err
	}
	p.skipWhitespace()
	start := p.current.Start
	if err := p.expect(lexer.TokenIdentifier, "CONSTRAINT"); err != nil {
		return nil, err
	}
	p.skipWhitespace()
	name, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected constraint name: %w", err)
	}
	clauses, err := p.parseDeferral(nil)
	if err != nil {
		return nil, err
	}
	if !clauses.written {
		return nil, ptaherr.At(start, fmt.Errorf("ALTER CONSTRAINT: only [NOT] DEFERRABLE and INITIALLY DEFERRED | IMMEDIATE are supported"))
	}
	operation := &ast.AlterConstraintOperation{ConstraintName: name, Initially: clauses.timingWritten}
	switch {
	case clauses.notDeferrable:
		operation.Deferrable = new(false)
	case clauses.deferrable:
		operation.Deferrable = new(true)
	}
	return operation, nil
}

// parseValidateConstraintOperation reads VALIDATE CONSTRAINT name, which the
// PostgreSQL family takes to check the rows a constraint added NOT VALID left
// unchecked.
func (p *Parser) parseValidateConstraintOperation() (ast.AlterOperation, error) {
	start := p.current.Start
	if err := p.expect(lexer.TokenIdentifier, "VALIDATE"); err != nil {
		return nil, err
	}
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "CONSTRAINT"); err != nil {
		return nil, fmt.Errorf("expected CONSTRAINT after VALIDATE: %w", err)
	}
	if !p.target.takesNotValid() {
		return nil, ptaherr.At(start, fmt.Errorf("VALIDATE CONSTRAINT: the %s dialect takes no VALIDATE CONSTRAINT", dialectName(p.dialect)))
	}
	p.skipWhitespace()
	name, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected constraint name: %w", err)
	}
	return &ast.ValidateConstraintOperation{ConstraintName: name}, nil
}

// parseEnableConstraintOperation reads ENABLE [VALIDATE] CONSTRAINT name,
// which Oracle takes to check every row against a disabled or unvalidated
// CHECK or foreign key and to enforce it from then on, as VALIDATE CONSTRAINT
// completes one on the PostgreSQL family. ENABLE NOVALIDATE enforces the
// constraint without checking the rows the table holds, a state no
// declaration states, and is refused.
func (p *Parser) parseEnableConstraintOperation() (ast.AlterOperation, error) {
	p.advance()
	p.skipWhitespace()
	if p.current.MatchIdentifierValue("NOVALIDATE") {
		return nil, ptaherr.At(p.current.Start, errors.New(
			"ENABLE NOVALIDATE CONSTRAINT leaves the rows the table holds unchecked, a state no declaration states; "+
				"write ENABLE VALIDATE CONSTRAINT"))
	}
	if p.current.MatchIdentifierValue("VALIDATE") {
		p.advance()
		p.skipWhitespace()
	}
	if err := p.expect(lexer.TokenIdentifier, "CONSTRAINT"); err != nil {
		return nil, fmt.Errorf("expected CONSTRAINT after ENABLE: %w", err)
	}
	p.skipWhitespace()
	name, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected constraint name: %w", err)
	}
	return &ast.ValidateConstraintOperation{ConstraintName: name}, nil
}

// parseNoCheckConstraintOperation reads NOCHECK CONSTRAINT name, which
// disables a CHECK or foreign key on a target with
// [capability.DisabledConstraints]. NOCHECK CONSTRAINT ALL names no
// constraint the schema declares, and is refused where it is applied.
func (p *Parser) parseNoCheckConstraintOperation() (ast.AlterOperation, error) {
	p.advance()
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "CONSTRAINT"); err != nil {
		return nil, fmt.Errorf("expected CONSTRAINT after NOCHECK: %w", err)
	}
	p.skipWhitespace()
	name, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected constraint name: %w", err)
	}
	return &ast.DisableConstraintOperation{ConstraintName: name}, nil
}

func (p *Parser) parseRenameOperation() (ast.AlterOperation, error) {
	if err := p.expect(lexer.TokenIdentifier, "RENAME"); err != nil {
		return nil, err
	}
	p.skipWhitespace()

	if p.current.MatchIdentifierValue("COLUMN") {
		return p.parseRenameColumnOperation()
	}
	if p.current.MatchIdentifierValue("CONSTRAINT") {
		return p.parseRenameConstraintOperation()
	}
	if p.target.grammar.AlterTable.RenameIndex &&
		(p.current.MatchIdentifierValue("INDEX") || p.current.MatchIdentifierValue("KEY")) {
		return p.parseRenameIndexOperation()
	}
	if !p.current.MatchIdentifierValue("TO") {
		// PostgreSQL's COLUMN keyword is optional: RENAME a TO b renames a
		// column.
		return p.parseRenameColumnAfterKeyword()
	}

	p.advance()
	p.skipWhitespace()
	newName, err := p.parseRenamedTableName()
	if err != nil {
		return nil, err
	}
	return &ast.RenameTableOperation{NewName: newName}, nil
}

// parseRenameConstraintOperation parses RENAME CONSTRAINT old TO new.
func (p *Parser) parseRenameConstraintOperation() (*ast.RenameConstraintOperation, error) {
	p.advance()
	p.skipWhitespace()
	from, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected constraint name after RENAME CONSTRAINT: %w", err)
	}
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "TO"); err != nil {
		return nil, fmt.Errorf("expected TO after the constraint name: %w", err)
	}
	p.skipWhitespace()
	to, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected new constraint name: %w", err)
	}
	return &ast.RenameConstraintOperation{From: from, To: to}, nil
}

// parseRenameIndexOperation parses the MySQL family's RENAME {INDEX | KEY} old
// TO new. The other engines have no such clause in ALTER TABLE, and there the
// words are read as RENAME [COLUMN] and refused at TO.
func (p *Parser) parseRenameIndexOperation() (*ast.RenameIndexOperation, error) {
	keyword := p.current.Value
	p.advance()
	p.skipWhitespace()
	from, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected index name after RENAME %s: %w", strings.ToUpper(keyword), err)
	}
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "TO"); err != nil {
		return nil, fmt.Errorf("expected TO after the index name: %w", err)
	}
	p.skipWhitespace()
	to, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected new index name: %w", err)
	}
	return &ast.RenameIndexOperation{From: from, To: to}, nil
}

func (p *Parser) parseRenameColumnOperation() (*ast.RenameColumnOperation, error) {
	if err := p.expect(lexer.TokenIdentifier, "COLUMN"); err != nil {
		return nil, err
	}
	p.skipWhitespace()
	return p.parseRenameColumnAfterKeyword()
}

// parseRenameColumnAfterKeyword reads old TO new after RENAME [COLUMN].
func (p *Parser) parseRenameColumnAfterKeyword() (*ast.RenameColumnOperation, error) {
	oldName, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected old column name: %w", err)
	}
	p.skipWhitespace()

	if err := p.expect(lexer.TokenIdentifier, "TO"); err != nil {
		return nil, fmt.Errorf("expected TO after old column name: %w", err)
	}
	p.skipWhitespace()

	newName, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected new column name: %w", err)
	}
	return &ast.RenameColumnOperation{OldName: oldName, NewName: newName}, nil
}

// parseAddOperation parses ADD COLUMN and ADD CONSTRAINT operations.
//
// One clause can declare two objects. On MySQL, `ADD FOREIGN KEY idx (a)
// REFERENCES p(id)` adds an unnamed key and names the index the server builds
// for it `idx`, which is the catalog `ADD INDEX idx (a), ADD FOREIGN KEY (a)
// REFERENCES p(id)` builds; see [Parser.foreignKeyBackingIndex]. So the clause
// becomes both operations, the index first, as a CREATE TABLE records the two.
// Answered with the index alone, the key is lost, and a schema file plans to
// drop it from the database the file built (stokaro/ptah#3743).
func (p *Parser) parseAddOperation() ([]ast.AlterOperation, error) {
	if err := p.expect(lexer.TokenIdentifier, "ADD"); err != nil {
		return nil, err
	}

	p.skipWhitespace()

	if p.takesAddList() && p.current.Type == lexer.TokenOperator && p.current.Value == "(" {
		return p.parseAddList()
	}
	if p.isAlterAddConstraintStart() {
		return p.parseAddedConstraint()
	}

	// COLUMN is optional even before the existence guard.
	if p.current.MatchIdentifierValue("COLUMN") {
		p.advance()
		p.skipWhitespace()
	}
	guardStart := p.current.Start
	ifNotExists, err := p.parseOptionalIfNotExists()
	if err != nil {
		return nil, err
	}
	if ifNotExists {
		if err := p.refuseAlterGuard("IF NOT EXISTS", "ADD COLUMN", "", guardStart); err != nil {
			return nil, err
		}
		p.skipWhitespace()
	}

	// Parse column definition
	column, err := p.parseColumnDefinition(nil)
	if err != nil {
		return nil, err
	}

	position, err := p.columnPosition()
	if err != nil {
		return nil, err
	}
	return []ast.AlterOperation{&ast.AddColumnOperation{Column: column, IfNotExists: ifNotExists, Position: position}}, nil
}

// takesAddList reports whether the dialect reads ADD (element, ...)
// ([descriptor.AlterTableGrammar.AddList]). A document read with no dialect
// takes what any of them does.
func (p *Parser) takesAddList() bool {
	return !p.target.known || p.target.grammar.AlterTable.AddList
}

// parseAddList reads the parenthesized list of ADD (element, ...), from its
// opening parenthesis, into one operation per column and constraint, in the
// order the list states them. Each element is a table constraint or a column
// definition without the COLUMN keyword. An empty list, a comma after the
// last element and any text between an element and the comma or parenthesis
// after it are refused, as Oracle refuses them.
func (p *Parser) parseAddList() ([]ast.AlterOperation, error) {
	p.advance()
	var operations []ast.AlterOperation
	for {
		p.skipWhitespace()
		added, err := p.parseAddListElement()
		if err != nil {
			return nil, err
		}
		operations = append(operations, added...)
		p.skipWhitespace()
		if p.current.Type != lexer.TokenOperator || p.current.Value != "," && p.current.Value != ")" {
			return nil, fmt.Errorf("expected ',' or ')' after an element of the ADD list, got %q", p.current.Value)
		}
		closes := p.current.Value == ")"
		p.advance()
		if closes {
			return operations, nil
		}
	}
}

// parseAddListElement reads one element of an ADD list: a table constraint, or
// a column definition without the COLUMN keyword.
func (p *Parser) parseAddListElement() ([]ast.AlterOperation, error) {
	if p.isAlterAddConstraintStart() {
		return p.parseAddedConstraint()
	}
	column, err := p.parseColumnDefinition(nil)
	if err != nil {
		return nil, err
	}
	return []ast.AlterOperation{&ast.AddColumnOperation{Column: column}}, nil
}

// parseAddedConstraint reads the table constraint, or the MySQL family's
// index, that an ADD clause or an element of an ADD list states, from its
// first word.
func (p *Parser) parseAddedConstraint() ([]ast.AlterOperation, error) {
	p.addingConstraint = true
	p.addedNotValid = false
	constraint, index, err := p.parseTableConstraint()
	p.addingConstraint = false
	if err != nil {
		return nil, err
	}
	if p.addedNotNull != nil {
		operation := p.addedNotNull
		p.addedNotNull = nil
		return []ast.AlterOperation{operation}, nil
	}
	if constraint != nil {
		constraint.NotValid = p.addedNotValid
	}
	// The gate admits an index for the MySQL family, so one arrives here
	// rather than being refused as it was while the gate held only the
	// constraint keywords (stokaro/ptah#2713, widened by #2778).
	var operations []ast.AlterOperation
	if index != nil {
		operations = append(operations, &ast.AddIndexOperation{Index: index})
	}
	if constraint != nil {
		operations = append(operations, &ast.AddConstraintOperation{Constraint: constraint})
	}
	return operations, nil
}

// oneOperation is the list [Parser.parseAlterOperation] answers for a clause
// that declares one operation.
func oneOperation(operation ast.AlterOperation, err error) ([]ast.AlterOperation, error) {
	if err != nil {
		return nil, err
	}
	return []ast.AlterOperation{operation}, nil
}

func (p *Parser) isAlterAddConstraintStart() bool {
	if p.current.Type != lexer.TokenIdentifier {
		return false
	}
	switch strings.ToUpper(p.current.Value) {
	case "CONSTRAINT", "PRIMARY", "UNIQUE", "FOREIGN", "CHECK", "EXCLUDE":
		return true
	case "NOT":
		return p.takesAddNotNull()
	case "KEY", "SPATIAL", "FULLTEXT":
		// MySQL and MariaDB add a secondary index this way, and both accept
		// every one of these spellings -- measured on 8.4 and 11.8. Left out of
		// the gate, `ADD KEY k (a)` fell through to the column parser and was
		// dropped without a word (stokaro/ptah#2778).
		return p.target.grammar.AlterTable.AddIndex
	case "INDEX":
		// `ADD INDEX` is MySQL's other spelling of the same statement, and
		// ClickHouse's data-skipping index. The dialect is what tells them
		// apart, exactly as it does for the table-body `INDEX` keyword.
		return p.target.grammar.AlterTable.AddIndex
	default:
		return false
	}
}

// takesAddNotNull reports whether the dialect reads ADD [CONSTRAINT name] NOT NULL
// column. A document read with no dialect takes what any of them does.
func (p *Parser) takesAddNotNull() bool {
	return !p.target.known || p.target.grammar.AlterTable.AddNotNull
}

// readAddedNotNull reads the rest of ADD [CONSTRAINT name] NOT NULL column, from
// NOT, into [Parser.addedNotNull]. The clause does what SET NOT NULL does and states
// the name. NOT VALID and NO INHERIT, which PostgreSQL 18 takes after the column,
// describe a NOT NULL the model has no field for, and the statement stops on them.
func (p *Parser) readAddedNotNull(name string) error {
	if err := p.expectWords("NOT", "NULL"); err != nil {
		return err
	}
	p.skipWhitespace()
	column, err := p.expectIdentifier()
	if err != nil {
		return fmt.Errorf("expected column name after NOT NULL: %w", err)
	}
	p.addedNotNull = &ast.AlterColumnOperation{
		ColumnName: column, Action: ast.AlterColumnSetNotNull, NotNullConstraintName: name,
	}
	return nil
}

// parseDropOperation parses DROP COLUMN operations.
// parseDropOperation parses the DROP forms of ALTER TABLE: a column, a named
// constraint, and the MySQL family's DROP PRIMARY KEY, DROP FOREIGN KEY,
// DROP CHECK and DROP INDEX or KEY.
//
// CONSTRAINT, IF and the MySQL keywords are read as keywords here, so a column
// that happens to carry one of those names has to be quoted, as it has to be on
// the server.
func (p *Parser) parseDropOperation() (ast.AlterOperation, error) {
	if err := p.expect(lexer.TokenIdentifier, "DROP"); err != nil {
		return nil, err
	}
	p.skipWhitespace()

	switch {
	case p.current.MatchIdentifierValue("CONSTRAINT"):
		p.advance()
		return p.parseDropNamedConstraint(&ast.DropConstraintOperation{}, "DROP CONSTRAINT")
	case p.current.MatchIdentifierValue("PRIMARY"):
		p.advance()
		p.skipWhitespace()
		if err := p.expect(lexer.TokenIdentifier, "KEY"); err != nil {
			return nil, fmt.Errorf("expected KEY after DROP PRIMARY: %w", err)
		}
		return &ast.DropConstraintOperation{PrimaryKey: true}, nil
	case p.current.MatchIdentifierValue("FOREIGN"):
		p.advance()
		p.skipWhitespace()
		if err := p.expect(lexer.TokenIdentifier, "KEY"); err != nil {
			return nil, fmt.Errorf("expected KEY after DROP FOREIGN: %w", err)
		}
		return p.parseDropNamedConstraint(&ast.DropConstraintOperation{ForeignKey: true}, "DROP FOREIGN KEY")
	case p.current.MatchIdentifierValue("CHECK"):
		if err := p.refuseDropCheck(p.current.Start); err != nil {
			return nil, err
		}
		p.advance()
		return p.parseDropNamedConstraint(&ast.DropConstraintOperation{Check: true}, "DROP CHECK")
	case p.current.MatchIdentifierValue("INDEX"), p.current.MatchIdentifierValue("KEY"):
		clause := "DROP " + strings.ToUpper(p.current.Value)
		p.advance()
		return p.parseDropNamedConstraint(&ast.DropConstraintOperation{Unique: true}, clause)
	}

	// Optional COLUMN keyword
	clause := "DROP"
	if p.current.MatchIdentifierValue("COLUMN") {
		clause = "DROP COLUMN"
		p.advance()
		p.skipWhitespace()
	}
	guardStart := p.current.Start
	ifExists, err := p.parseOptionalIfExists()
	if err != nil {
		return nil, err
	}
	if ifExists {
		if err := p.refuseAlterGuard("IF EXISTS", clause, "", guardStart); err != nil {
			return nil, err
		}
	}
	columnName, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected column name: %w", err)
	}
	operation := &ast.DropColumnOperation{ColumnName: columnName, IfExists: ifExists}
	operation.Cascade, err = p.parseOptionalDropBehavior()
	if err != nil {
		return nil, err
	}
	return operation, nil
}

// parseDropNamedConstraint reads [IF EXISTS] name [CASCADE | RESTRICT] onto a
// DROP CONSTRAINT operation whose kind the caller already set. clause is the
// DROP clause as written, which a refused guard names.
func (p *Parser) parseDropNamedConstraint(operation *ast.DropConstraintOperation, clause string) (ast.AlterOperation, error) {
	p.skipWhitespace()
	guardStart := p.current.Start
	ifExists, err := p.parseOptionalIfExists()
	if err != nil {
		return nil, err
	}
	guardKey := capability.DropConstraintIfExists
	if operation.Unique {
		guardKey = capability.DropIndexIfExists
	}
	if ifExists {
		if err := p.refuseAlterGuard("IF EXISTS", clause, guardKey, guardStart); err != nil {
			return nil, err
		}
	}
	name, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected constraint name: %w", err)
	}
	operation.ConstraintName = name
	operation.IfExists = ifExists
	cascade, err := p.parseOptionalDropBehavior()
	if err != nil {
		return nil, err
	}
	if cascade {
		return nil, ptaherr.At(p.previous.Start, fmt.Errorf(
			"DROP CONSTRAINT %s CASCADE: CASCADE also drops the objects that depend on "+
				"the constraint, which a schema file does not list; drop them by name",
			name))
	}
	return operation, nil
}

// parseModifyOperation parses the MySQL family's MODIFY [COLUMN], which states
// a whole new column definition.
//
// The clause is read as MySQL's, which replaces the column's definition, so a
// dialect with another MODIFY, or none, is refused rather than read as MySQL's
// (stokaro/ptah#3920). PostgreSQL, CockroachDB, YugabyteDB, SQLite, SQL Server
// and Spanner have no such clause: PostgreSQL 18.6 answers `syntax error at or
// near "MODIFY"`, where the reader planned ALTER COLUMN ... TYPE. Oracle's
// MODIFY changes only the attributes it states, and ClickHouse's is not
// measured, so neither is read as MySQL's. A document read with no dialect
// keeps the clause.
func (p *Parser) parseModifyOperation() (*ast.ModifyColumnOperation, error) {
	if err := p.refuseModify(); err != nil {
		return nil, err
	}
	p.advance()
	p.skipWhitespace()
	if p.current.MatchIdentifierValue("COLUMN") {
		p.advance()
		p.skipWhitespace()
	}
	return p.modifiedDefinition()
}

func (p *Parser) modifiedDefinition() (*ast.ModifyColumnOperation, error) {
	p.modifyColumn = true
	column, err := p.parseColumnDefinition(nil)
	p.modifyColumn = false
	if err != nil {
		return nil, err
	}
	position, err := p.columnPosition()
	if err != nil {
		return nil, err
	}
	return &ast.ModifyColumnOperation{Column: column, Position: position}, nil
}

// refuseModify refuses ALTER TABLE ... MODIFY where the dialect's MODIFY is
// not the MySQL one the reader applies; see [Parser.parseModifyOperation].
func (p *Parser) refuseModify() error {
	modify := p.target.grammar.AlterTable.Modify
	switch {
	case p.dialect == "" || modify == descriptor.ModifyDefinition || p.columnTypesOnly && modify == descriptor.ModifyOther:
		return nil
	case modify == descriptor.ModifyOther:
		return ptaherr.At(p.current.Start, fmt.Errorf(
			"MODIFY in ALTER TABLE: %s's MODIFY is not MySQL's, which replaces the column's "+
				"definition and is the one Ptah reads; state the column as it should be in CREATE TABLE", p.dialect))
	default:
		return ptaherr.At(p.current.Start, fmt.Errorf(
			"MODIFY in ALTER TABLE: %s has no MODIFY clause; change the column with "+
				"ALTER COLUMN, or state it as it should be in CREATE TABLE", p.dialect))
	}
}

// parseAlterColumnOperation parses ALTER [COLUMN] name.
//
// Two grammars share the words. PostgreSQL, and MySQL for its default, follow
// the name with one action -- SET DEFAULT, DROP NOT NULL, TYPE -- that changes
// one property. SQL Server follows it with a whole new definition, which is
// what MODIFY states on MySQL. A document read without a dialect takes the
// action form when an action keyword follows the name, and the definition
// otherwise.
// parseAlterIndexVisibility reads `ALTER INDEX name VISIBLE | INVISIBLE`, as
// MySQL spells it, or `ALTER INDEX name [NOT] IGNORED`, as MariaDB does; each
// engine answers ERROR 1064 to the other's words. MariaDB takes KEY for INDEX.
func (p *Parser) parseAlterIndexVisibility() (ast.AlterOperation, error) {
	p.advance()
	p.skipWhitespace()
	p.advance()
	p.skipWhitespace()
	name, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected index name after ALTER INDEX: %w", err)
	}
	p.skipWhitespace()
	start := p.current.Start
	keyword := strings.ToUpper(p.current.Value)
	if p.current.Type != lexer.TokenIdentifier || !p.atVisibilityWord(keyword) {
		return nil, ptaherr.At(start, fmt.Errorf("expected VISIBLE, INVISIBLE, IGNORED or NOT IGNORED after ALTER INDEX %s",
			name))
	}
	p.keyOptions = keyOptions{}
	if err := p.readKeyVisibility(indexElement, keyword, start); err != nil {
		return nil, err
	}
	return &ast.AlterIndexVisibilityOperation{IndexName: name, Invisible: p.keyOptions.invisible}, nil
}
