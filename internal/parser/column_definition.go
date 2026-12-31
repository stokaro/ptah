package parser

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/internal/chtype"
	"ptah.run/internal/collatedkey"
	"ptah.run/internal/lexer"
	"ptah.run/internal/pgcollation"
)

func (p *Parser) handleNotNull(column *ast.ColumnNode) error {
	if p.nullColumn == column && p.target.grammar.Columns.RejectNullConflict {
		return ptaherr.At(p.current.Start, fmt.Errorf("column %s declares both NULL and NOT NULL", column.Name))
	}
	p.notNullColumn = column
	// Handle NOT NULL
	p.advance()
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "NULL"); err != nil {
		return fmt.Errorf("expected NULL after NOT: %w", err)
	}
	column.SetNotNull()
	column.ExplicitNull = false
	return nil
}

func (p *Parser) handleNull(column *ast.ColumnNode) error {
	if p.notNullColumn == column {
		switch {
		case p.target.grammar.Columns.RejectNullConflict:
			return ptaherr.At(p.current.Start, fmt.Errorf("column %s declares both NULL and NOT NULL", column.Name))
		case p.target.grammar.Columns.NotNullWins:
			p.advance()
			return nil
		}
	}
	// Explicit NULL (default behavior)
	if p.identityColumn == column {
		return identityNullError(p.current.Start)
	}
	p.advance()
	column.Nullable = true
	column.ExplicitNull = true
	p.nullColumn = column
	return nil
}

// identityNullError refuses NULL on a column with an IDENTITY property, which
// is NOT NULL whatever the definition says.
func identityNullError(position int) error {
	return ptaherr.At(position, fmt.Errorf("an IDENTITY column is NOT NULL, and SQL Server 2025 answers Msg 8147 to NULL on one"))
}

func (p *Parser) handlePrimaryKey(column *ast.ColumnNode) error {
	// Handle PRIMARY KEY
	p.advance()
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "KEY"); err != nil {
		return fmt.Errorf("expected KEY after PRIMARY: %w", err)
	}
	column.SetPrimary()
	return nil
}

func (p *Parser) handleAutoIncrement(column *ast.ColumnNode) {
	// Handle AUTO_INCREMENT / AUTOINCREMENT
	p.advance()
	column.SetAutoIncrement()
}

// handleIdentityProperty reads T-SQL's IDENTITY property, `IDENTITY [(seed,
// increment)]`, which is how `ptah db read` describes a SQL Server identity
// column. The pair is written whole or not at all, and each value is an
// integer with an optional sign: measured on SQL Server 2025, IDENTITY(1) and
// IDENTITY(0x10, 1) are Msg 102 and IDENTITY(1.0, 1) is Msg 2752. A bare
// IDENTITY leaves the start and the increment unset, which the renderer writes
// as IDENTITY(1,1), the pair the server records for it.
//
// The column is NOT NULL, as the server records an identity column whether or
// not the definition says so. Read as nullable, a column the definition left
// without NOT NULL would be planned as `ALTER COLUMN ... NULL`, which the
// server refuses with Msg 8147; and so is an explicit NULL, which is refused
// here.
//
// A dialect whose grammar has no IDENTITY property refuses the word as any
// column attribute the parser does not read.
func (p *Parser) handleIdentityProperty(column *ast.ColumnNode) error {
	if p.target.known && !p.target.grammar.Columns.IdentityProperty {
		return ptaherr.At(p.current.Start, fmt.Errorf("unsupported column attribute: IDENTITY"))
	}
	if p.nullColumn == column {
		return identityNullError(p.current.Start)
	}
	p.identityColumn = column
	column.SetNotNull()
	p.advance()
	p.skipWhitespace()
	if !p.current.MatchOperatorValue("(") {
		column.SetIdentity("", "", "")
		return nil
	}
	p.advance()
	seed, err := p.identityPropertyValue("seed")
	if err != nil {
		return err
	}
	if err := p.expect(lexer.TokenOperator, ","); err != nil {
		return fmt.Errorf("IDENTITY takes a seed and an increment: %w", err)
	}
	increment, err := p.identityPropertyValue("increment")
	if err != nil {
		return err
	}
	if err := p.expect(lexer.TokenOperator, ")"); err != nil {
		return fmt.Errorf("expected ')' after the IDENTITY increment: %w", err)
	}
	column.SetIdentity("", seed, increment)
	return nil
}

// identityPropertyValue reads one value of an IDENTITY pair, an integer with
// an optional sign, in the spelling the server records: a plus sign is
// dropped, as IDENTITY(+3, +4) is recorded as 3 and 4.
func (p *Parser) identityPropertyValue(name string) (string, error) {
	p.skipWhitespace()
	sign := ""
	if p.current.MatchOperatorValue("-") || p.current.MatchOperatorValue("+") {
		sign = strings.TrimPrefix(p.current.Value, "+")
		p.advance()
		p.skipWhitespace()
	}
	value := p.current.Value
	if p.current.Type != lexer.TokenIdentifier || value == "" || strings.Trim(value, "0123456789") != "" {
		return "", ptaherr.At(p.current.Start, fmt.Errorf("expected the IDENTITY %s as an integer: got %q", name, value))
	}
	p.advance()
	return sign + value, nil
}

// handleDefault reads a column's DEFAULT clause.
//
// A column has one default, so a second DEFAULT on the same column is
// refused. The engines do not agree on what it means: PostgreSQL 18 refuses
// `a int DEFAULT 1 DEFAULT 3` with "multiple default values specified", and
// SQLite 3 keeps the last one and inserts 3. Read either way, one of the two
// values the author wrote is lost without a word.
func (p *Parser) handleDefault(column *ast.ColumnNode) error {
	if _, computed := p.computedKind(column.GeneratedKind); !computed && (column.GeneratedExpression != "" || column.IdentityGeneration != "") {
		return ptaherr.At(p.current.Start, fmt.Errorf("column %s declares both DEFAULT and a generation clause", column.Name))
	}
	if column.Default != nil {
		return ptaherr.At(p.current.Start, fmt.Errorf(
			"column %s carries a second DEFAULT: a column has one default; remove one of them", column.Name))
	}
	if _, computed := p.computedKind(column.GeneratedKind); computed {
		return ptaherr.At(p.current.Start, fmt.Errorf(
			"column %s carries a second value: it takes one of DEFAULT and %s; remove one of them",
			column.Name, computedKeywords(p.target.grammar.Columns.ComputedKinds)))
	}
	p.advance()
	p.skipWhitespace()
	start := p.current.Start
	defaultValue, err := p.parseDefaultValue()
	if err != nil {
		return fmt.Errorf("expected default value: %w", err)
	}
	if err := p.refuseRelativeTimeDefault(column, defaultValue, start); err != nil {
		return err
	}
	if defaultValue.Expression != "" {
		column.SetDefaultExpression(defaultValue.Expression)
	} else {
		column.SetDefault(defaultValue.Value)
	}

	return nil
}

// handleColumnCheck reads a CHECK written on a column, under name when the
// column wrote `CONSTRAINT name` in front of it.
//
// The model keeps one CHECK on a column, and a column may carry several:
// PostgreSQL 18.6 creates two constraints for `a int CHECK (a > 0) CHECK (a <
// 10)`, named `h2_a_check` and `h2_a_check1`. The first stays on the column.
// Each later one is read as the table-level CHECK it is equivalent to, which is
// where a renderer writes it back. Kept on the column, the second would replace
// the first, and a comparison against the database the same file built would
// plan the first for DROP.
//
// A column ALTER TABLE adds or modifies has no table body to carry a second
// CHECK, so one there is refused rather than dropped. MariaDB refuses the second
// CHECK on any column: measured on 11.8.9, `a int CHECK (a > 0) CHECK (a < 10)`
// is ERROR 1064, and a MariaDB document is refused the same way. MySQL 8.4.11
// numbers the two `_chk_1` and `_chk_2`.
func (p *Parser) handleColumnCheck(table *ast.CreateTableNode, column *ast.ColumnNode, name string) error {
	position := p.current.Start
	p.advance()
	p.skipWhitespace()
	checkExpr, err := p.parseCheckExpressionOnPath()
	if err != nil {
		return fmt.Errorf("expected check expression: %w", err)
	}
	if table != nil {
		p.columnChecks = append(p.columnChecks, columnCheck{column: column.Name, expression: checkExpr, position: position})
	}
	if column.Check == "" {
		column.SetCheck(checkExpr)
		column.SetCheckName(name)
		return nil
	}
	if refusal := p.target.grammar.Columns.SecondCheckRefusal; refusal != "" {
		return ptaherr.At(position, fmt.Errorf("column %s carries a second CHECK: %s", column.Name, refusal))
	}
	if table == nil {
		return ptaherr.At(position, fmt.Errorf(
			"column %s carries a second CHECK: a column added or modified by ALTER TABLE "+
				"keeps one CHECK; add the next with ALTER TABLE ... ADD CHECK",
			column.Name))
	}
	table.AddConstraint(&ast.ConstraintNode{Type: ast.CheckConstraint, Name: name, Expression: checkExpr})
	// CockroachDB names a column's CHECKs after the table's, so the element
	// keeps the column that wrote it.
	table.Elements[len(table.Elements)-1].OfColumn = column
	return nil
}

// refuseColumnReferences refuses a column-level REFERENCES clause where the
// dialect's descriptor refuses it, as the mysql dialect's does, and answers nil
// for every other dialect.
//
// What MySQL builds from the clause depends on the server version, and the
// reader does not know the version: internal/sqlschema reads a SQL schema file
// with its dialect alone, and neither --server-version nor the version of a
// connected database reaches it. Measured after `CREATE TABLE p (id int
// PRIMARY KEY)`:
//
//	                                         MySQL 8.4.11     MySQL 9.7.2, 26.7.0
//	CREATE TABLE c (a int REFERENCES p(id))  nothing built    foreign key c_ibfk_1, index a
//	ALTER TABLE c ADD COLUMN a int           nothing built    foreign key c_ibfk_1, index a
//	  REFERENCES p(id)
//
// Read as a foreign key, the clause adds a relationship an 8.4 source never
// had, and rendering the model back emits an ALTER TABLE ... ADD CONSTRAINT
// for it (stokaro/ptah#2791). Read as nothing, it drops a key 9.7 and 26.7
// build. Either reading is wrong on one of the lines Ptah certifies, so the
// clause is refused, and the message says what each line does (stokaro/ptah#3760).
// A table-level FOREIGN KEY builds the same key on every line.
//
// The named spelling, `a INT CONSTRAINT f REFERENCES parents(id)`, does not
// reach this refusal: every line answers ERROR 1064 to it, and
// refuseMySQLColumnConstraint refuses it with every other column kind MySQL
// takes no name before.
//
// MariaDB is deliberately not gated. Measured on MariaDB 10.11.19, 11.8.9 and
// 12.3.3, both spellings are enforced there and both build a backing index,
// so on that engine the clause means what Ptah reads it to mean.
//
// A parse with no dialect is not gated either, for the reason
// parseFunctionalKeyPart states in reverse: this syntax is not one engine's
// alone, so a dialect-neutral document carrying it is not yet wrong. The
// refusal belongs to the target that would be misread, and only the MySQL
// reader knows it is that target.
//
// The returned error satisfies errors.Is(err, [ptaherr.ErrUnsupportedFeature])
// and errors.As against *[ptaherr.CapabilityError].
func (p *Parser) refuseColumnReferences() error {
	refusal := p.target.grammar.Columns.ReferencesRefusal
	if refusal == "" {
		return nil
	}
	return ptaherr.At(p.current.Start, &ptaherr.CapabilityError{
		Dialect: p.dialect,
		Feature: "column-level REFERENCES without a server version",
		Err:     ptaherr.ErrUnsupportedFeature,
		Message: "a column-level REFERENCES clause: " + refusal,
	})
}

// refuseModifyReferences refuses a REFERENCES clause in the column definition
// of an ALTER TABLE ... MODIFY where the dialect's MODIFY takes none, as the
// MySQL family's takes none, and answers nil everywhere else.
//
// Measured on MySQL 8.4.11, 9.7.2 and 26.7.0 and on MariaDB 10.11.19, 11.8.9
// and 12.3.3, after `CREATE TABLE c (id int, a int)`: `ALTER TABLE c MODIFY a
// int REFERENCES p(id)` answers ERROR 1064 on every line, and so does MODIFY
// COLUMN, while ADD COLUMN takes the same clause. Read, the clause gives the
// column a foreign key: against a MariaDB database, `ptah schema apply` planned
// ADD CONSTRAINT fk_c_a for a file the server refuses to run (stokaro/ptah#3759).
//
// The spellings with CONSTRAINT in front are refuseMySQLColumnConstraint's,
// which knows what each engine takes CONSTRAINT before in a MODIFY.
func (p *Parser) refuseModifyReferences() error {
	if !p.target.grammar.Columns.ModifyRefusesReferences || !p.modifyColumn {
		return nil
	}
	return ptaherr.At(p.current.Start, fmt.Errorf(
		"REFERENCES in ALTER TABLE ... MODIFY: %s takes no REFERENCES clause in a "+
			"MODIFY column definition, and answers ERROR 1064 (42000) to one; add the key with "+
			"ALTER TABLE ... ADD FOREIGN KEY", p.dialect))
}

func (p *Parser) handleReferences(table *ast.CreateTableNode, column *ast.ColumnNode, name string) error {
	position := p.current.Start
	// Handle REFERENCES
	p.advance()
	at := p.current.Start
	fkRef, err := p.parseForeignKeyReference([]string{column.Name}, nil)
	if err != nil {
		return fmt.Errorf("expected foreign key reference: %w", err)
	}
	if fkRef.Period {
		return ptaherr.At(at, errPeriodOnColumn)
	}

	if column.ForeignKey == nil {
		fkRef.Name = name
		column.ForeignKey = fkRef
		return nil
	}
	if table == nil {
		return ptaherr.At(position, fmt.Errorf("column %s carries a second REFERENCES clause: add the next key with ALTER TABLE ... ADD FOREIGN KEY", column.Name))
	}
	// Keep the first key on the column. Additional keys have their own
	// names, referential actions and deferral clauses.
	table.AddConstraint(&ast.ConstraintNode{
		Type: ast.ForeignKeyConstraint, Name: name, Columns: []string{column.Name}, Reference: fkRef, Facets: fkRef.Facets,
	})
	fkRef.Facets = schemaext.Facets{}
	table.Elements[len(table.Elements)-1].OfColumn = column
	return nil
}

func (p *Parser) handleAs(column *ast.ColumnNode) error {
	if err := p.checkGeneration(column); err != nil {
		return err
	}
	// Handle AS (for generated columns)
	// Handle MySQL/MariaDB virtual columns (AS (expression) STORED)
	p.advance()
	p.skipWhitespace()

	expression, err := p.readGenerationExpression()
	if err != nil {
		return err
	}

	generatedKind := ""
	p.skipWhitespace()
	if p.current.Type == lexer.TokenIdentifier {
		storageType := strings.ToUpper(p.current.Value)
		if storageType == "STORED" || storageType == "VIRTUAL" ||
			(storageType == "PERSISTED" && p.target.grammar.Columns.PersistedComputedColumns) {
			generatedKind = storageType
			p.advance()
		}
	}
	// T-SQL's bare AS (expr) is computed on read. Read with no kind, it would
	// take the target's default, which on SQL Server is PERSISTED, and a file
	// describing a computed column would build a stored one.
	if generatedKind == "" && p.target.grammar.Columns.PersistedComputedColumns {
		generatedKind = "VIRTUAL"
	}

	generated, err := p.expressionOnPath(expression)
	if err != nil {
		return ptaherr.At(p.current.Start, err)
	}
	column.SetGenerated(generated, generatedKind)
	return nil
}

// readGenerationExpression reads the parenthesized expression of a generated
// column, and returns it without its parentheses.
func (p *Parser) readGenerationExpression() (string, error) {
	p.skipWhitespace()
	open := p.current.Start
	if err := p.expect(lexer.TokenOperator, "("); err != nil {
		return "", fmt.Errorf("expected '(' for generated expression: %w", err)
	}
	tokens, err := p.readGroup(open, "generation expression")
	if err != nil {
		return "", err
	}
	return tokenValues(tokens), nil
}

func (p *Parser) checkGeneration(column *ast.ColumnNode) error {
	if column.Default != nil || column.GeneratedExpression != "" || column.IdentityGeneration != "" {
		return ptaherr.At(p.current.Start, fmt.Errorf("column %s already has a default or generation clause", column.Name))
	}
	return nil
}

func (p *Parser) handleGenerated(column *ast.ColumnNode) error {
	if err := p.checkGeneration(column); err != nil {
		return err
	}
	p.advance()
	p.skipWhitespace()

	switch strings.ToUpper(p.current.Value) {
	case "BY":
		p.advance()
		if err := p.expect(lexer.TokenIdentifier, "DEFAULT"); err != nil {
			return fmt.Errorf("expected DEFAULT after GENERATED BY: %w", err)
		}
		if err := p.expect(lexer.TokenIdentifier, "AS"); err != nil {
			return fmt.Errorf("expected AS after GENERATED BY DEFAULT: %w", err)
		}
		return p.handleGeneratedIdentity(column, "BY_DEFAULT")
	case "ALWAYS":
		p.advance()
	default:
		return ptaherr.At(p.current.Start, fmt.Errorf("expected ALWAYS or BY after GENERATED: got %q", p.current.Value))
	}

	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "AS"); err != nil {
		return fmt.Errorf("expected AS after ALWAYS: %w", err)
	}
	p.skipWhitespace()
	if p.current.Type == lexer.TokenIdentifier && strings.EqualFold(p.current.Value, "IDENTITY") {
		return p.handleGeneratedIdentity(column, "ALWAYS")
	}
	if p.target.grammar.Routines.Body == descriptor.RoutineTransactSQL && p.current.MatchIdentifierValue("ROW") {
		return p.readRowBoundary(column)
	}

	expression, err := p.readGenerationExpression()
	if err != nil {
		return err
	}

	// STORED and VIRTUAL both, the way handleAs above already reads them.
	//
	// The two paths took different keyword sets until Oracle rendered the one
	// this path did not know: `GENERATED ALWAYS AS ("size" * 2) VIRTUAL` is
	// what an Oracle virtual column is, and reading Ptah's own rendered file
	// back answered `unsupported column attribute: VIRTUAL`. Every fixture
	// reached the other path, where VIRTUAL has always been accepted, so the
	// asymmetry cost nothing until a renderer produced the spelling that
	// separates them (stokaro/ptah#1875).
	generatedKind := ""
	p.skipWhitespace()
	if p.current.Type == lexer.TokenIdentifier {
		storageType := strings.ToUpper(p.current.Value)
		if storageType == "STORED" || storageType == "VIRTUAL" {
			generatedKind = storageType
			p.advance()
		}
	}

	generated, err := p.expressionOnPath(expression)
	if err != nil {
		return ptaherr.At(p.current.Start, err)
	}
	column.SetGenerated(generated, generatedKind)

	return nil
}

func (p *Parser) handleGeneratedIdentity(column *ast.ColumnNode, generation string) error {
	if err := p.expect(lexer.TokenIdentifier, "IDENTITY"); err != nil {
		return fmt.Errorf("expected IDENTITY after GENERATED AS: %w", err)
	}
	read, err := p.parseGeneratedIdentityOptions()
	if err != nil {
		return err
	}
	column.SetIdentity(generation, read.start, read.increment)
	column.SetIdentityOptions(read.options)
	return nil
}

// generatedIdentity is what the parenthesized list after IDENTITY states:
// START and INCREMENT, and the list as written.
type generatedIdentity struct {
	start, increment, options string
}

func (p *Parser) parseGeneratedIdentityOptions() (generatedIdentity, error) {
	var read generatedIdentity
	p.skipWhitespace()
	if p.current.Type != lexer.TokenOperator || p.current.Value != "(" {
		return read, nil
	}
	open := p.current.Start
	optionsStart := p.current.End
	p.advance()
	for !p.endsGroups() {
		p.skipWhitespace()
		if p.current.Type == lexer.TokenOperator && p.current.Value == ")" {
			read.options = strings.TrimSpace(p.input[optionsStart:p.current.Start])
			p.advance()
			return read, nil
		}
		if p.current.Type != lexer.TokenIdentifier {
			p.advance()
			continue
		}

		switch strings.ToUpper(p.current.Value) {
		case "START":
			read.start = p.parseIdentityOptionValue("WITH")
		case "INCREMENT":
			read.increment = p.parseIdentityOptionValue("BY")
		default:
			p.advance()
		}
	}
	return generatedIdentity{}, unterminatedGroup(open, "identity option list")
}

func (p *Parser) parseIdentityOptionValue(optionalKeyword string) string {
	p.advance()
	p.skipWhitespace()
	if p.current.Type == lexer.TokenIdentifier && strings.EqualFold(p.current.Value, optionalKeyword) {
		p.advance()
		p.skipWhitespace()
	}
	if p.endsGroups() || p.current.Type == lexer.TokenOperator && p.current.Value == ")" {
		return ""
	}
	value := p.current.Value
	p.advance()
	if value == "-" || value == "+" {
		p.skipWhitespace()
	}
	if (value == "-" || value == "+") && p.current.Type == lexer.TokenIdentifier {
		value += p.current.Value
		p.advance()
	}
	return value
}

func (p *Parser) handleCollate(column *ast.ColumnNode) error {
	// Handle PostgreSQL/MySQL COLLATE
	p.advance()
	p.skipWhitespace()

	if p.target.qualifiedCollations {
		return p.readCollationName(column)
	}
	if p.target.collations {
		name, ok := collatedkey.CollationName(p.current)
		if !ok {
			return ptaherr.At(p.current.Start, fmt.Errorf("expected collation name: %q is not a name", p.current.Value))
		}
		p.advance()
		column.Collate = name
		return nil
	}
	var collation string
	switch p.current.Type {
	case lexer.TokenString:
		// Quoted collation name like "C"
		collation = p.current.Value
		p.advance()
	case lexer.TokenIdentifier:
		// Unquoted collation name
		collation = p.current.Value
		p.advance()
	default:
		return ptaherr.At(p.current.Start, fmt.Errorf("expected collation name: got %s", p.current.Type))
	}

	column.Collate = collation

	return nil
}

// readCollationName reads the collation a column names on a dialect whose
// descriptor states Columns.Collations, as the server reads it: a name or a
// schema and a name, each an identifier, an unquoted one folded to lower case.
// A string constant names no collation there; PostgreSQL 17 answers `COLLATE
// 'C'` with a syntax error.
func (p *Parser) readCollationName(column *ast.ColumnNode) error {
	start := p.current.Start
	parts, err := p.parseIdentifierParts("collation name")
	if err != nil {
		return err
	}
	name, err := pgcollation.FromWritten(parts...)
	if err != nil {
		return ptaherr.At(start, err)
	}
	column.Collate = name.Model()
	return nil
}

// handleColumnComment reads a column's COMMENT clause as the text the server
// stores: the string constant decoded, without its keyword and quotes. A
// column that carries two keeps the last, as MySQL 8.4.11 keeps it
// (stokaro/ptah#3874).
func (p *Parser) handleColumnComment(column *ast.ColumnNode) error {
	p.advance()
	text, err := p.stringConstant("column comment")
	if err != nil {
		return err
	}
	column.SetComment(text)
	return nil
}

func (p *Parser) parseColumnConstraintsAndAttributes(table *ast.CreateTableNode, column *ast.ColumnNode) error {
	var err error
	// The constraint a deferral clause belongs to: PostgreSQL attaches one to
	// the constraint written just before it.
	last := columnClause{}
	// Whether that constraint was a CHECK, which ENFORCED may follow.
	lastCheck := false
	// What the enforcement clauses after that constraint said.
	var enforced enforcement
	p.definitions++
	for {
		// Check for timeout to prevent infinite loops
		if err := p.checkTimeout(); err != nil {
			return err
		}

		p.skipWhitespace()

		if p.current.Type != lexer.TokenIdentifier || p.atStatementEnd() || p.endsAddClause() {
			break
		}

		keyword := strings.ToUpper(p.current.Value)
		if p.columnPositionFollows(table, keyword) {
			break
		}
		if p.isColumnAttribute(keyword) {
			if err := p.parseColumnAttribute(columnClauseKind(last, lastCheck), &enforced); err != nil {
				return err
			}
			applyColumnEnforcement(table, column, last, enforced)
			continue
		}
		if p.startsColumnDeferral(keyword) {
			if err := p.parseColumnDeferral(table, column, last, &enforced); err != nil {
				return err
			}
			applyColumnEnforcement(table, column, last, enforced)
			continue
		}
		if last.key != "" && (keyword == "USING" || keyword == "WITH") {
			if err := p.refuseKeyIndexClause(last.key); err != nil {
				return err
			}
		}
		if p.claimOwnerColumnOption(column) {
			last, lastCheck, enforced = columnClause{}, false, enforcement{}
			continue
		}
		before := snapshotColumnClauses(table, column)
		checks := p.markColumnChecks(column)
		err = p.parseColumnConstraintOrAttribute(table, column, keyword)
		if err != nil {
			return err
		}
		last = before.clauseRead(table, column)
		lastCheck = p.markColumnChecks(column) != checks
		enforced = enforcement{}
	}

	return nil
}

func (p *Parser) columnPositionFollows(table *ast.CreateTableNode, keyword string) bool {
	return table == nil && p.target.grammar.Keys.Options && (keyword == "FIRST" || keyword == "AFTER")
}

func (p *Parser) startsColumnDeferral(keyword string) bool {
	return keyword == "DEFERRABLE" || keyword == "INITIALLY" || (keyword == "NOT" && p.nextIsDeferrable())
}

func (p *Parser) parseColumnConstraintOrAttribute(table *ast.CreateTableNode, column *ast.ColumnNode, keyword string) error {
	if kind, computed := p.computedKind(keyword); computed {
		return p.handleComputed(column, kind)
	}
	read, known := columnClauseReader(keyword)
	if !known {
		return ptaherr.At(p.current.Start, fmt.Errorf("unsupported column attribute: %s", keyword))
	}
	return read(p, table, column)
}

// columnClauseReader returns the reader of the column constraint or attribute
// keyword opens, and false for a word that opens none the shared grammar
// reads. [columnClauseStart] asks it too, so an owner's column option ends
// where one of these clauses begins and the two cannot disagree.
func columnClauseReader(keyword string) (func(p *Parser, table *ast.CreateTableNode, column *ast.ColumnNode) error, bool) {
	switch keyword {
	case "NOT":
		return func(p *Parser, _ *ast.CreateTableNode, column *ast.ColumnNode) error { return p.handleNotNull(column) }, true
	case "NULL":
		return func(p *Parser, _ *ast.CreateTableNode, column *ast.ColumnNode) error { return p.handleNull(column) }, true
	case "PRIMARY":
		return func(p *Parser, table *ast.CreateTableNode, column *ast.ColumnNode) error {
			return p.handlePrimaryKeyAttribute(table, column)
		}, true
	case "UNIQUE":
		return func(p *Parser, table *ast.CreateTableNode, column *ast.ColumnNode) error {
			return p.handleColumnUnique(table, column)
		}, true
	case "AUTO_INCREMENT", "AUTOINCREMENT":
		return func(p *Parser, _ *ast.CreateTableNode, column *ast.ColumnNode) error {
			p.handleAutoIncrement(column)
			return nil
		}, true
	case "IDENTITY":
		return func(p *Parser, _ *ast.CreateTableNode, column *ast.ColumnNode) error {
			return p.handleIdentityProperty(column)
		}, true
	case "DEFAULT":
		return func(p *Parser, _ *ast.CreateTableNode, column *ast.ColumnNode) error { return p.handleDefault(column) }, true
	case "CHECK":
		return func(p *Parser, table *ast.CreateTableNode, column *ast.ColumnNode) error {
			return p.handleColumnCheck(table, column, "")
		}, true
	case "CONSTRAINT":
		return func(p *Parser, table *ast.CreateTableNode, column *ast.ColumnNode) error {
			return p.handleColumnConstraint(table, column)
		}, true
	case "REFERENCES":
		return (*Parser).readColumnReferences, true
	case "AS":
		return func(p *Parser, _ *ast.CreateTableNode, column *ast.ColumnNode) error { return p.handleAs(column) }, true
	case "GENERATED":
		return func(p *Parser, _ *ast.CreateTableNode, column *ast.ColumnNode) error {
			return p.handleGenerated(column)
		}, true
	case "COLLATE":
		return func(p *Parser, _ *ast.CreateTableNode, column *ast.ColumnNode) error { return p.handleCollate(column) }, true
	case "COMMENT":
		return func(p *Parser, _ *ast.CreateTableNode, column *ast.ColumnNode) error {
			return p.handleColumnComment(column)
		}, true
	default:
		return nil, false
	}
}

// readColumnReferences reads a column's REFERENCES clause where the statement
// and the dialect take one.
func (p *Parser) readColumnReferences(table *ast.CreateTableNode, column *ast.ColumnNode) error {
	if err := p.refuseModifyReferences(); err != nil {
		return err
	}
	if err := p.refuseColumnReferences(); err != nil {
		return err
	}
	return p.handleReferences(table, column, "")
}

// columnClauseStart reports whether word opens a column constraint or
// attribute: a clause [columnClauseReader] reads, an enforcement clause, a
// deferral, or MySQL's VISIBLE and INVISIBLE. The shared grammar reads no
// column visibility and refuses the word where the clause starts, which is
// where a default written before it has to end: read into `DEFAULT 1 + 2
// INVISIBLE`, the word would become part of the default and the column would
// be visible.
func columnClauseStart(word string) bool {
	keyword := strings.ToUpper(word)
	_, known := columnClauseReader(keyword)
	switch keyword {
	case "ENFORCED", "DEFERRABLE", "INITIALLY", "VISIBLE", "INVISIBLE":
		return true
	default:
		return known
	}
}

// opensColumnClause reports whether word opens a column clause on the
// dialect being read: one [columnClauseStart] names, a computed kind the
// dialect's grammar states, or a word of its
// [descriptor.ColumnGrammar.UnreadClauses], which the column definition then
// refuses as an unsupported column attribute.
func (p *Parser) opensColumnClause(word string) bool {
	if _, computed := p.computedKind(word); computed {
		return true
	}
	if slices.ContainsFunc(p.target.grammar.Columns.UnreadClauses, func(clause string) bool {
		return strings.EqualFold(clause, word)
	}) {
		return true
	}
	return columnClauseStart(word)
}

// computedKind returns the computed kind of the dialect's grammar that word
// names, and false where it names none.
func (p *Parser) computedKind(word string) (descriptor.ComputedKind, bool) {
	for _, kind := range p.target.grammar.Columns.ComputedKinds {
		if strings.EqualFold(kind.Keyword, word) {
			return kind, true
		}
	}
	return descriptor.ComputedKind{}, false
}

// handleComputed reads a clause that gives the column a value computed from
// an expression, such as ClickHouse's `MATERIALIZED a + b * c`, into the
// column's generated kind and expression. The expression is read as a DEFAULT
// is and kept as written. A kind whose expression is optional and that is
// followed by the end of the column or by a COMMENT reads an empty expression.
//
// A column takes one such clause or one DEFAULT: measured on ClickHouse 24.10
// and 26.10, `x Int64 MATERIALIZED 1 DEFAULT 2` is a syntax error, so the
// second clause is refused here too.
func (p *Parser) handleComputed(column *ast.ColumnNode, kind descriptor.ComputedKind) error {
	if column.Default != nil || column.GeneratedKind != "" || column.GeneratedExpression != "" {
		return ptaherr.At(p.current.Start, fmt.Errorf(
			"column %s carries a second value: it takes one of DEFAULT and %s; remove one of them",
			column.Name, computedKeywords(p.target.grammar.Columns.ComputedKinds)))
	}
	p.advance()
	p.skipWhitespace()
	if !p.computedExpressionFollows(kind) {
		if !kind.ExpressionOptional {
			return ptaherr.At(p.current.Start, fmt.Errorf("expected %s expression", kind.Keyword))
		}
		column.SetGenerated("", kind.Keyword)
		return nil
	}
	start := p.current.Start
	if _, err := p.parseDefaultValue(); err != nil {
		return fmt.Errorf("expected %s expression: %w", kind.Keyword, err)
	}
	column.SetGenerated(strings.TrimSpace(p.input[start:p.previous.End]), kind.Keyword)
	return nil
}

// computedExpressionFollows reports whether an expression starts at the
// cursor, after kind. Only the end of the column ends the clause there: a
// comma, a closing parenthesis or the end of the statement. Any other token
// starts the expression, a word that opens a column clause included, since
// ClickHouse reads the expression first: 24.10 and 26.11 read `x UInt8
// MATERIALIZED ttl + 1`, `x UInt8 ALIAS codec` and `x UInt8 EPHEMERAL
// statistics + 1` as expressions over the columns ttl, codec and statistics,
// and answer a syntax error at the d of `x UInt8 EPHEMERAL TTL d + INTERVAL 1
// DAY`. Read as the clause, the expression would be refused, or lost to a
// column TTL.
//
// A kind whose expression is optional stands alone before a COMMENT too, as
// [descriptor.ComputedKind.ExpressionOptional] states: ClickHouse 26.11 reads
// `x UInt8 EPHEMERAL COMMENT 'c'` as an EPHEMERAL without an expression and
// prints the column so in SHOW CREATE TABLE. It answers a syntax error for
// `x UInt8 EPHEMERAL comment + 1`, and the parser refuses it as well.
func (p *Parser) computedExpressionFollows(kind descriptor.ComputedKind) bool {
	switch {
	case p.current.Type == lexer.TokenEOF, p.current.Type == lexer.TokenSemicolon,
		p.current.MatchOperatorValue(","), p.current.MatchOperatorValue(")"):
		return false
	default:
		return !kind.ExpressionOptional || !p.current.MatchIdentifierValue("COMMENT")
	}
}

// computedKeywords lists the computed kinds of a grammar for a message.
func computedKeywords(kinds []descriptor.ComputedKind) string {
	words := make([]string, len(kinds))
	for i, kind := range kinds {
		words[i] = kind.Keyword
	}
	return strings.Join(words, ", ")
}

// handleColumnConstraint reads `CONSTRAINT <name> <constraint>` on a column.
// A CONSTRAINT written without a name is handleSymbolLessColumnConstraint's.
//
// On the MySQL family, refuseMySQLColumnConstraint answers first: MySQL takes
// a name only before CHECK, MariaDB only before REFERENCES and, in a MODIFY,
// before nothing, and each answers ERROR 1064 to every other kind. The
// branches below read what it lets pass.
//
// PostgreSQL takes a name before every column constraint -- measured on
// PostgreSQL 17.11, in front of NOT NULL, UNIQUE, PRIMARY KEY, CHECK, DEFAULT
// and REFERENCES alike. Ptah read
// exactly one of them, and refused the rest by naming the keyword that followed
// the name:
//
//	parent_id INTEGER CONSTRAINT fk_child_parent REFERENCES parent(id)
//	-> unsupported column constraint "REFERENCES"
//
// which points at a word that works perfectly well on its own, one token to the
// left (stokaro/ptah#2161).
//
// CHECK and REFERENCES are read, because [ast.ColumnNode.CheckName] and
// [ast.ForeignKeyRef.Name] are places the name survives to DDL. UNIQUE and
// PRIMARY KEY are read into the table-level constraint they describe, which is
// the level the model can carry a name for.
//
// NOT NULL is read into [ast.ColumnNode.NotNullConstraintName], which exists
// because PostgreSQL 18 persists the name as an addressable catalog object --
// pg_constraint contype 'n', keyed to the column through conkey, droppable and
// renamable by name. Whether the target can keep it is decided by
// [capability.NamedNotNullConstraints] at validation and rendering, not here:
// see the NOT branch below.
//
// DEFAULT is refused, and deliberately. A default is a value with nowhere to
// keep a name and no table-level form to read one into, and PostgreSQL records
// nothing for it at all. Reading the file would drop the name, the renderer
// would emit an unnamed default, and every later comparison would report a
// difference no apply can settle. A refusal is worse than reading the file and
// better than permanent drift.
//
// SQL Server is the exception: sys.default_constraints carries the name, the
// owning column and is_system_named, so the identity is real there, and the
// DEFAULT branch reads the name where the descriptor says the target keeps it
// ([descriptor.Columns.NamedDefaults]).
func (p *Parser) handleColumnConstraint(table *ast.CreateTableNode, column *ast.ColumnNode) error {
	start := p.current.Start
	p.advance()
	p.skipWhitespace()
	if p.constraintSymbolOmitted(columnConstraintKindWords) {
		return p.handleSymbolLessColumnConstraint(table, column, start)
	}
	name, err := p.expectIdentifier()
	if err != nil {
		return fmt.Errorf("expected column constraint name: %w", err)
	}
	p.skipWhitespace()
	if err := p.refuseMySQLColumnConstraint(start, name); err != nil {
		return err
	}
	switch {
	case p.current.MatchIdentifierValue("CHECK"):
		return p.handleColumnCheck(table, column, name)
	case p.current.MatchIdentifierValue("REFERENCES"):
		return p.handleReferences(table, column, name)
	case p.current.MatchIdentifierValue("UNIQUE"):
		return p.namedSingleColumnConstraint(table, column, name, ast.UniqueConstraint)
	case p.current.MatchIdentifierValue("NOT"):
		// The name is taken on every dialect whose grammar has the spelling,
		// and refused later where the target cannot keep it, by the layer that
		// knows the target: a parser that refused here would reject a file
		// PostgreSQL 18 accepts and round-trips, and the dialect alone cannot
		// tell PostgreSQL 18, which keeps the name, from PostgreSQL 17, which
		// records nothing (stokaro/ptah#2161). The MySQL family has no such
		// spelling, and refuseMySQLColumnConstraint refused it above.
		if err := p.handleNotNull(column); err != nil {
			return err
		}
		column.SetNotNullConstraintName(name)
		return nil
	case p.current.MatchIdentifierValue("DEFAULT") && p.target.namedDefaults:
		// The target keeps the name: SQL Server lists the default in
		// sys.default_constraints under it, and the reader reads it back.
		if err := p.handleDefault(column); err != nil {
			return err
		}
		column.Default.ConstraintName = name
		return nil
	case p.current.MatchIdentifierValue("PRIMARY"):
		// Reading the column-level spelling is correct only because the name
		// survives the render. A renderer that collapses a single-column
		// primary key back into the column drops the name on the way out --
		// `CONSTRAINT c_pk PRIMARY KEY (b)` applies as `t_pkey` on PostgreSQL
		// 17 while --dry-run answers `Schema is synced` -- and reading the name
		// here would hand it to that path to lose just as quietly. With the
		// name surviving, reading it is what keeps it.
		return p.namedSingleColumnPrimaryKey(table, column, name)
	default:
		// DEFAULT stays refused: a default is a value with nowhere to put a
		// constraint name and no table-level form to read one into the way
		// UNIQUE and PRIMARY KEY have (stokaro/ptah#2161).
		//
		// The advice is to drop the name rather than to move it, because on
		// PostgreSQL the name has nowhere to go on either side -- it accepts the
		// syntax and records nothing. Accepting a name no reader can return
		// would make every later comparison report a difference no apply can
		// settle.
		return ptaherr.At(p.current.Start, fmt.Errorf(
			"named column constraint %q: Ptah has nowhere to keep a "+
				"name on %s, and does not read one back from a database, so write the "+
				"constraint without a name; a name is kept on NOT NULL, CHECK, "+
				"REFERENCES, UNIQUE and PRIMARY KEY",
			name, p.refusedColumnConstraintKeyword(),
		))
	}
}

// refusedColumnConstraintKeyword spells the constraint a refusal is about.
//
// Every branch above returns, so the only keyword that reaches the refusal is
// one none of them took -- DEFAULT in practice. It carried a `NOT` -> `NOT NULL`
// case while a named NOT NULL was refused, because the cursor sits on one token
// and `on NOT` names half a keyword; that case is gone with the refusal it
// served (stokaro/ptah#2161).
func (p *Parser) refusedColumnConstraintKeyword() string {
	return strings.ToUpper(p.current.Value)
}

// namedSingleColumnPrimaryKey reads `CONSTRAINT <name> PRIMARY KEY` on a column,
// consuming the KEY that PRIMARY requires.
func (p *Parser) namedSingleColumnPrimaryKey(
	table *ast.CreateTableNode,
	column *ast.ColumnNode,
	name string,
) error {
	if err := p.namedSingleColumnConstraint(table, column, name, ast.PrimaryKeyConstraint); err != nil {
		return err
	}
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "KEY"); err != nil {
		return fmt.Errorf("expected KEY after PRIMARY: %w", err)
	}
	p.claimOwnerKeyModifier(table.Constraints[len(table.Constraints)-1])
	return nil
}

// namedSingleColumnConstraint reads a named UNIQUE or PRIMARY KEY written on a
// column and records it as the table constraint it is.
//
// `b INTEGER CONSTRAINT uq UNIQUE` and `UNIQUE (b) CONSTRAINT uq` describe the
// same catalog row, and the second spelling is the one Ptah's model can carry a
// name for: ColumnNode keeps Unique and Primary as booleans with nowhere to put
// one. Reading the first into the second keeps the name instead of dropping it,
// which is what made these two forms refusals rather than reads
// (stokaro/ptah#2161).
//
// This is not a rewrite of the operator's DDL. It is the same constraint, read
// at the level that holds its name; a renderer writes it back at table level,
// which every supported engine accepts and which is what Ptah already emits for
// a composite key.
func (p *Parser) namedSingleColumnConstraint(
	table *ast.CreateTableNode,
	column *ast.ColumnNode,
	name string,
	kind ast.ConstraintType,
) error {
	if table == nil {
		return ptaherr.At(p.current.Start, fmt.Errorf(
			"named column constraint %q: a %s constraint is read at table "+
				"level, and this column has no table to attach it to",
			name, kind))
	}
	p.advance()
	constraint := &ast.ConstraintNode{
		Type:    kind,
		Name:    name,
		Columns: []string{column.Name},
	}
	if kind == ast.UniqueConstraint {
		p.skipWhitespace()
		nullsDistinct, err := p.parseNullsDistinctClause()
		if err != nil {
			return err
		}
		constraint.NullsDistinct = nullsDistinct
		p.claimOwnerKeyModifier(constraint)
	}
	table.AddConstraint(constraint)
	return nil
}

func (p *Parser) handlePrimaryKeyAttribute(table *ast.CreateTableNode, column *ast.ColumnNode) error {
	if table == nil {
		return p.handlePrimaryKey(column)
	}
	handled, err := p.handlePrimaryKeyOrInlineTableConstraint(table, column)
	if err != nil {
		return err
	}
	if handled {
		return nil
	}
	return p.handlePrimaryKey(column)
}

func (p *Parser) handlePrimaryKeyOrInlineTableConstraint(table *ast.CreateTableNode, column *ast.ColumnNode) (bool, error) {
	p.advance()
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "KEY"); err != nil {
		return false, fmt.Errorf("expected KEY after PRIMARY: %w", err)
	}
	constraint := &ast.ConstraintNode{Type: ast.PrimaryKeyConstraint}
	modified := p.claimOwnerKeyModifier(constraint)
	p.skipWhitespace()
	if !p.current.MatchOperatorValue("(") {
		if modified {
			constraint.Columns = []string{column.Name}
			table.AddConstraint(constraint)
		} else {
			column.SetPrimary()
		}
		return true, nil
	}

	if err := p.parseTableColumnList(constraint, p.parseConstraintColumn); err != nil {
		return false, err
	}
	table.AddConstraint(constraint)
	return true, nil
}

// parseColumnDefinition parses a column definition.
func (p *Parser) parseColumnDefinition(table *ast.CreateTableNode) (*ast.ColumnNode, error) {
	p.skipWhitespace()
	if err := p.refuseLikeAsColumnName(); err != nil {
		return nil, err
	}

	// Get column name
	columnName, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected column name: %w", err)
	}

	p.skipWhitespace()
	return p.parseColumnDefinitionAfterName(table, columnName)
}

// parseColumnDefinitionAfterName reads the rest of a column definition whose
// name the caller has already read.
func (p *Parser) parseColumnDefinitionAfterName(table *ast.CreateTableNode, columnName string) (*ast.ColumnNode, error) {
	p.skipWhitespace()
	typeStart := p.current.Start
	// Get column type. SQLite permits columns without an explicit type.
	columnType, err := p.parseOptionalColumnType()
	if err != nil {
		return nil, fmt.Errorf("expected column type: %w", err)
	}
	if columnType, err = p.columnTypeOnPath(columnType); err != nil {
		return nil, ptaherr.At(p.current.Start, err)
	}

	column := ast.NewColumn(columnName, columnType)
	p.recordColumnTypeStart(column, typeStart)
	// Added before its constraints are read, so the table body records the
	// column ahead of the table-level elements its own clauses add: a second
	// CHECK on the column, or a named UNIQUE or PRIMARY KEY. MySQL numbers
	// an unnamed CHECK in the order the body writes it, and `a int CHECK (a >
	// 0) CHECK (a < 10)` names the first `_chk_1` (stokaro/ptah#3741).
	if table != nil {
		table.AddColumn(column)
	}
	if p.target.nullableTypes && !chtype.AdmitsNull(columnType) {
		// ClickHouse inverts SQL's default: a bare type is NOT NULL, and
		// nullability is spelled in the type as Nullable(T), which its
		// descriptor states as Comparison.NullableTypes. Reading a column
		// the ClickHouse renderer wrote -- which omits NOT NULL for exactly
		// that reason -- as nullable is what stopped `a Int32` from being
		// usable as a sorting key on the way back in (stokaro/ptah#1571).
		column.SetNotNull()
	}
	err = p.parseColumnConstraintsAndAttributes(table, column)
	if err != nil {
		return nil, err
	}

	if err := p.refuseGuardedColumnAttributes(table, columnName, typeStart); err != nil {
		return nil, err
	}
	return column, nil
}

func (p *Parser) parseOptionalColumnType() (string, error) {
	switch {
	case p.current.Type == lexer.TokenIdentifier && isColumnConstraintStart(p.current.Value):
		return "", nil
	case p.atStatementEnd() || p.current.MatchOperatorValue(",") || p.current.MatchOperatorValue(")"):
		return "", nil
	default:
		return p.parseColumnType()
	}
}

func isColumnConstraintStart(value string) bool {
	switch strings.ToUpper(value) {
	case "NOT", "NULL", "PRIMARY", "UNIQUE", "AUTO_INCREMENT", "AUTOINCREMENT", "DEFAULT", "CHECK", "REFERENCES", "COMMENT", "COLLATE", "GENERATED", "AS":
		return true
	default:
		return false
	}
}
