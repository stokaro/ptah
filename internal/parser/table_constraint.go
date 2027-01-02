package parser

import (
	"cmp"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/internal/lexer"
	"ptah.run/internal/mysqlindex"
)

// parseCheckExpression parses a CHECK constraint expression.
func (p *Parser) parseCheckExpression() (string, error) {
	p.skipWhitespace()
	open := p.current.Start

	// Expect opening parenthesis
	if err := p.expect(lexer.TokenOperator, "("); err != nil {
		return "", fmt.Errorf("expected '(' for check expression: %w", err)
	}
	tokens, err := p.readGroup(open, "CHECK expression")
	if err != nil {
		return "", err
	}

	// A line comment would comment out the closing parenthesis the renderer
	// writes after the expression.
	var expr strings.Builder
	for _, token := range tokens {
		if !token.IsLineComment() {
			expr.WriteString(token.Value)
		}
	}
	return expr.String(), nil
}

// parseForeignKeyReference parses a REFERENCES clause.
func (p *Parser) parseForeignKeyReference(localColumns []string, facets *schemaext.Facets) (*ast.ForeignKeyRef, error) {
	p.skipWhitespace()

	// Get referenced table name
	tableName, err := p.parseReferencedTableName()
	if err != nil {
		return nil, err
	}

	p.skipWhitespace()

	if !p.current.MatchOperatorValue("(") {
		if !p.target.grammar.ReferencesPrimaryKey {
			return nil, ptaherr.At(p.current.Start, fmt.Errorf("REFERENCES %s: name the referenced columns in parentheses", tableName))
		}
		return p.finishForeignKey(&ast.ForeignKeyRef{Table: tableName}, localColumns, facets)
	}
	p.advance()

	p.skipWhitespace()

	// Get referenced column names
	var columnNames []string
	period := false
	for {
		marked := p.readPeriodMarker()
		columnName, err := p.expectIdentifier()
		if err != nil {
			return nil, fmt.Errorf("expected column name in REFERENCES: %w", err)
		}
		columnNames = append(columnNames, columnName)

		p.skipWhitespace()
		if marked {
			period = true
			if err := p.refuseKeyTail(errPeriodNotLast); err != nil {
				return nil, err
			}
		}
		if !p.current.MatchOperatorValue(",") {
			break
		}
		p.advance()
		p.skipWhitespace()
	}

	p.skipWhitespace()

	// Expect closing parenthesis
	if err := p.expect(lexer.TokenOperator, ")"); err != nil {
		return nil, fmt.Errorf("expected ')' after column name in REFERENCES: %w", err)
	}

	fkRef := &ast.ForeignKeyRef{
		Table:  tableName,
		Column: columnNames[0],
		Period: period,
	}
	if len(columnNames) > 1 {
		fkRef.Columns = columnNames
	}

	return p.finishForeignKey(fkRef, localColumns, facets)
}

func (p *Parser) finishForeignKey(fkRef *ast.ForeignKeyRef, localColumns []string, facets *schemaext.Facets) (*ast.ForeignKeyRef, error) {
	match, err := p.readMatchType()
	if err != nil {
		return nil, err
	}
	fkRef.Match = match
	if facets == nil {
		facets = &fkRef.Facets
	}
	if err := p.parseReferentialActions(fkRef, localColumns, facets); err != nil {
		return nil, err
	}
	return fkRef, nil
}

// parseReferentialActions reads the optional ON DELETE and ON UPDATE clauses
// after a reference's column list onto fkRef.
func (p *Parser) parseReferentialActions(fkRef *ast.ForeignKeyRef, localColumns []string, facets *schemaext.Facets) error {
	for {
		p.skipWhitespace()

		if p.current.Type != lexer.TokenIdentifier || strings.ToUpper(p.current.Value) != "ON" {
			break
		}

		p.advance() // consume ON
		p.skipWhitespace()
		if !p.current.MatchIdentifierValue("DELETE") && !p.current.MatchIdentifierValue("UPDATE") {
			return ptaherr.At(p.current.Start, fmt.Errorf("expected DELETE or UPDATE after ON in foreign key, got %q", p.current.Value))
		}
		action := strings.ToUpper(p.current.Value)
		p.advance()
		p.skipWhitespace()

		// Get the action value (CASCADE, SET NULL, etc.)
		var actionValue string
		if p.current.Type == lexer.TokenIdentifier {
			actionValue = strings.ToUpper(p.current.Value)
			p.advance()

			// Handle multi-word actions such as SET NULL and NO ACTION. The
			// latter is emitted by database readers, so leaving ACTION behind
			// makes Ptah unable to parse SQL it generated from a live schema.
			if actionValue == "SET" || actionValue == "NO" {
				p.skipWhitespace()
				if p.current.Type == lexer.TokenIdentifier {
					actionValue += " " + strings.ToUpper(p.current.Value)
					p.advance()
				}
			}
		}

		switch action {
		case "DELETE":
			fkRef.OnDelete = actionValue
		case "UPDATE":
			fkRef.OnUpdate = actionValue
		}

		p.skipWhitespace()
		for p.claimOwnerReferenceOption(action, actionValue, localColumns, facets) {
			p.skipWhitespace()
		}
	}

	return nil
}

// handleTableConstraintName reads the CONSTRAINT keyword and the symbol after
// it, when the element has them.
//
// The symbol is optional on the MySQL family, and a CONSTRAINT written without
// one leaves the element unnamed, exactly as if the keyword were absent; see
// admitSymbolLessTableConstraint.
func (p *Parser) handleTableConstraintName(constraint *ast.ConstraintNode) error {
	if !p.current.MatchIdentifierValue("CONSTRAINT") {
		return nil
	}
	start := p.current.Start
	p.advance()
	p.skipWhitespace()

	if p.constraintSymbolOmitted(tableElementKindWords) {
		return p.admitSymbolLessTableConstraint(start)
	}
	name, err := p.expectIdentifier()
	if err != nil {
		return fmt.Errorf("expected constraint name: %w", err)
	}
	constraint.Name = name
	p.skipWhitespace()

	return p.refuseConstraintBeforeIndex(start)
}

func (p *Parser) handleTableConstraintPrimaryKey(constraint *ast.ConstraintNode) error {
	p.advance()
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "KEY"); err != nil {
		return fmt.Errorf("expected KEY after PRIMARY: %w", err)
	}
	constraint.Type = ast.PrimaryKeyConstraint
	// The MySQL family takes the method before the parts as well as after
	// them: `PRIMARY KEY USING HASH (id)`.
	if p.readsKeyOptions() {
		p.skipWhitespace()
		constraint.UsingMethod = p.readIndexAccessMethod()
	}
	p.claimOwnerKeyModifier(constraint)
	return nil
}

func (p *Parser) handleTableConstraintUnique(constraint *ast.ConstraintNode) error {
	p.advance()
	p.skipWhitespace()
	keyworded := p.currentIsIndexKeyword()
	if keyworded {
		p.advance()
		p.skipWhitespace()
	}
	// The name is read whether or not KEY or INDEX preceded it. The MySQL-family
	// grammar is `UNIQUE [INDEX|KEY] [name] (key_part, ...)` and both optional
	// parts are optional independently: measured on MySQL 26.7 and MariaDB
	// 12.3, `UNIQUE uq (a)`, `UNIQUE (a)`, `UNIQUE KEY uq (a)` and
	// `UNIQUE KEY (a)` all create the index, and the first was refused here
	// because the name was read only inside the KEY branch
	// (stokaro/ptah#2776).
	//
	// The BARE form is read for those dialects alone, because the same position
	// is a keyword elsewhere: PostgreSQL writes `CONSTRAINT c UNIQUE NULLS NOT
	// DISTINCT (col)`, and a reader that took the next identifier for a name
	// would call that index `NULLS` -- which is how gating this too widely broke
	// a MariaDB fixture that parses with no dialect at all. After KEY or INDEX
	// no dialect puts a keyword there, so that name is read whatever the
	// document was declared as, exactly as before.
	if (keyworded || p.target.grammar.Keys.BareUniqueName) && p.currentIsUniqueName() {
		name, err := p.expectIdentifier()
		if err != nil {
			return err
		}
		constraint.Name = name
		p.skipWhitespace()
	}
	p.indexAccessMethod = p.readIndexAccessMethod()
	constraint.Type = ast.UniqueConstraint
	p.claimOwnerKeyModifier(constraint)

	return nil
}

// uniqueClauseKeywords are the words that may stand where a unique key's name
// goes and are not names.
//
// Both are load-bearing and both were measured by breaking them:
//
//   - USING opens the access method. `UNIQUE USING BTREE (a)` names no index
//     and both servers call it after its column, so reading USING as the name
//     renames the index silently.
//   - NULLS opens PostgreSQL's `UNIQUE NULLS [NOT] DISTINCT (col)`. Reading it
//     as a name did not merely mis-name anything: the MySQL family refuses that
//     clause on purpose (stokaro/ptah#2788), and a parse that consumed NULLS as
//     an identifier walked past the refusal entirely.
var uniqueClauseKeywords = []string{"USING", "NULLS"}

// currentIsUniqueName reports whether the cursor sits on a name rather than on
// a clause that may take its place.
func (p *Parser) currentIsUniqueName() bool {
	if !p.currentStartsIdentifier() {
		return false
	}
	for _, keyword := range uniqueClauseKeywords {
		if strings.EqualFold(p.current.Value, keyword) {
			return false
		}
	}
	return true
}

// readIndexAccessMethod reads the MySQL family's optional `USING {BTREE|HASH}`
// and answers the method it asked for, empty where the clause is absent or
// asks for the default.
//
// Stepping over the clause and discarding it is the least wrong of three
// answers while nothing can hold the value: refusing would refuse ordinary DDL
// both engines accept, and a table-body UNIQUE that stays a
// schemamodel.Constraint has nowhere to put a method. It is carried for the
// same reason a prefix length is (stokaro/ptah#2770): the element becomes the
// unique INDEX the server builds, and an index has somewhere to keep it.
//
// A discard is observable. Measured 2026-09-03 on InnoDB,
// `KEY k USING HASH (a)`:
//
//	MySQL 8.4.11    INDEX_TYPE BTREE, and SHOW CREATE TABLE drops the clause
//	MariaDB 11.8.9  INDEX_TYPE HASH, and SHOW CREATE TABLE prints it back
//
// [mysqlindex.Method] holds the rest of that measurement, including why BTREE
// is not carried and why the answer belongs to the storage engine rather than
// to the dialect. See stokaro/ptah#2825.
//
// The result outlives this call on p.indexAccessMethod, and what keeps it from
// outliving its element is that both element kinds able to carry the clause --
// UNIQUE, and a plain KEY or INDEX -- assign the answer unconditionally,
// including the empty one. The remaining kinds that become an index, SPATIAL
// and FULLTEXT, take no USING clause and supply their own prefix, which wins.
// A guard clearing the field between elements is deliberately absent: no input
// reaches a stale read, so nothing could measure it, and an unmeasurable guard
// is a second answer to a question that already has one.
func (p *Parser) readIndexAccessMethod() string {
	// `USING INDEX` names no method: it opens PostgreSQL's key made of an
	// existing index, which [Parser.parseKeyUsingIndex] reads.
	if p.current.Type != lexer.TokenIdentifier || !strings.EqualFold(p.current.Value, "USING") || p.nextIsWord("INDEX") {
		return ""
	}
	p.advance()
	p.skipWhitespace()
	if p.current.Type != lexer.TokenIdentifier {
		return ""
	}
	method := mysqlindex.Method(p.current.Value)
	p.advance()
	p.skipWhitespace()
	return method
}

func (p *Parser) handleTableConstraintForeignKey(constraint *ast.ConstraintNode) error {
	p.advance()
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "KEY"); err != nil {
		return fmt.Errorf("expected KEY after FOREIGN: %w", err)
	}
	constraint.Type = ast.ForeignKeyConstraint
	return p.readForeignKeyIndexName()
}

// readForeignKeyIndexName takes the optional identifier the MySQL family
// allows between FOREIGN KEY and the column list.
//
// Measured 2026-09-03 against `CREATE TABLE parents (id INT PRIMARY KEY)`, the
// name declares the backing INDEX rather than the constraint symbol:
// `FOREIGN KEY zidx (a) REFERENCES parents(id)` and
// `KEY zidx (a), FOREIGN KEY (a) REFERENCES parents(id)` leave MySQL 8.4.11
// with the same catalog -- symbol `child_ibfk_1`, index `zidx` -- so what the
// name builds is a node Ptah already has. parseTableConstraint turns it into
// that index rather than into a field beside the constraint.
//
// Reading it is gated on the MySQL family for the reason
// parseFunctionalKeyPart states: the syntax renders on those engines alone,
// and a dialect-neutral document is one meant to render anywhere. PostgreSQL
// refuses the spelling, and so does a parse with no dialect -- as both did
// before this was read at all, but now saying which engines have it rather
// than only that a parenthesis was expected.
func (p *Parser) readForeignKeyIndexName() error {
	p.foreignKeyIndexName = ""
	p.skipWhitespace()
	if !p.currentStartsIdentifier() {
		return nil
	}
	name := p.current.Value
	if !p.target.grammar.Keys.ForeignKeyIndexName {
		return ptaherr.At(p.current.Start, fmt.Errorf(
			"an index name after FOREIGN KEY is the MySQL family's alone; "+
				"%s has no such syntax, so write the key as FOREIGN KEY (columns) and "+
				"declare the index %q separately", describeFunctionalKeyDialect(p.dialect), name))
	}
	var err error
	p.foreignKeyIndexName, err = p.expectIdentifier()
	return err
}

// foreignKeyBackingIndex answers the index a FOREIGN KEY's optional name
// declares, and nil when it declares none.
//
// A name written beside an explicit CONSTRAINT symbol declares nothing:
// measured on MySQL 8.4.11 and MariaDB 11.8.9 alike,
// `CONSTRAINT zsym FOREIGN KEY zidx (a) REFERENCES parents(id)` records `zsym`
// for the index as well, so `zidx` is gone the moment a symbol is present.
// Reading it into an index would model an object neither server has, and every
// later comparison would report a difference no apply settles. It is accepted
// and ignored, which is what the engine does with it.
//
// Without a symbol, the engine decides what the name is, and the grammar's
// ForeignKeyIndexNameNamesKey states it. Where it is the key's own name, as on
// MariaDB, it becomes the symbol and declares no index of its own: the key's
// index takes the key's name, as it does for any named key. Read as an index
// beside an unnamed key, the key takes a derived name instead, and a schema
// file plans to rename it against the database the file built
// (stokaro/ptah#3743). Where the name is the index's alone, as on MySQL, the
// key is named like any other unnamed key.
func (p *Parser) foreignKeyBackingIndex(constraint *ast.ConstraintNode) *ast.IndexNode {
	if constraint.Type != ast.ForeignKeyConstraint || p.foreignKeyIndexName == "" {
		return nil
	}
	if constraint.Name != "" {
		return nil
	}
	if p.target.grammar.Keys.ForeignKeyIndexNameNamesKey {
		constraint.Name = p.foreignKeyIndexName
		return nil
	}
	index := &ast.IndexNode{
		Name:    p.foreignKeyIndexName,
		Columns: constraint.Columns,
		Parts:   indexPartsFromConstraintColumns(constraint.ColumnParts),
	}
	if p.foreignKeyIndexes == nil {
		p.foreignKeyIndexes = make(map[*ast.IndexNode]bool)
	}
	p.foreignKeyIndexes[index] = true
	return index
}

// ForeignKeyIndex reports whether index is the index a MySQL `FOREIGN KEY
// name (columns)` clause names in the AST this parser returned, rather than
// one the table body declares on its own.
//
// The server builds that index for the key, and treats it as the key's: it
// drops the index once another index begins with the same columns, which it
// never does to an index the author declared. A renderer has no use for the
// difference, since an index written out is declared, so no AST node carries
// it; the reader of this parse's declarations asks here.
func (p *Parser) ForeignKeyIndex(index *ast.IndexNode) bool { return p.foreignKeyIndexes[index] }

func (p *Parser) handleTableConstraintCheck(constraint *ast.ConstraintNode) {
	p.advance()
	constraint.Type = ast.CheckConstraint
}

// handleTableConstraintAssume reads the keyword of an ASSUME constraint on an
// engine that has one, which requires a name. Any other engine refuses it as a
// kind it does not know.
func (p *Parser) handleTableConstraintAssume(constraint *ast.ConstraintNode) error {
	if !p.target.grammar.Constraints.Assume {
		return ptaherr.At(p.current.Start, errors.New("unsupported constraint type: ASSUME"))
	}
	if constraint.Name == "" {
		return ptaherr.At(p.current.Start, errors.New("an ASSUME constraint needs a name: write CONSTRAINT name ASSUME condition"))
	}
	p.advance()
	constraint.Type = ast.AssumeConstraint
	return nil
}

// handleTableConstraintTypedIndex reads `SPATIAL|FULLTEXT INDEX|KEY [name] (cols)`.
//
// Assigning ast.UniqueConstraint and the fixed name "SPATIAL_INDEX" to SPATIAL
// loses the access method, replaces whatever the author called the index, and
// gives every spatial index in a document the same identity. Worse than losing
// them: a UNIQUE constraint is a promise the
// declaration never made, and planning one against a spatial column either
// fails or adds a uniqueness guarantee nobody asked for (stokaro/ptah#2711).
//
// The grammar is `{SPATIAL|FULLTEXT} [INDEX|KEY] [name] (key_part, ...)`, and
// every optional part of it is optional here. Requiring INDEX made this reader
// unable to load a dump: both dumpers NORMALIZE to KEY, so a table created with
// `SPATIAL INDEX` comes back out of mysqldump and mariadb-dump as
// `SPATIAL KEY`, and no dump of a database holding a spatial or full-text index
// could be read at all (stokaro/ptah#2747).
//
// The keyword itself is optional too, which is easy to miss because no dumper
// writes that form. Measured on MySQL 26.7 and MariaDB 12.3:
// `FULLTEXT ft_b (bio)` and `SPATIAL sp_g (geom)` both create the index and
// both report the expected INDEX_TYPE. Refusing them would make this reader
// stricter than either engine on valid SQL somebody hand-wrote.
//
// The name is read here rather than left to the caller because these forms put
// it in the same position `INDEX` does, and an unnamed one keeps the empty
// string so the dialect's own naming applies rather than a shared invention.
func (p *Parser) handleTableConstraintTypedIndex(constraint *ast.ConstraintNode) error {
	p.advance()
	p.skipWhitespace()
	if p.currentIsIndexKeyword() {
		p.advance()
		p.skipWhitespace()
	}
	if p.currentStartsIdentifier() {
		name, err := p.expectIdentifier()
		if err != nil {
			return err
		}
		constraint.Name = name
		p.skipWhitespace()
	}
	return nil
}

// currentIsIndexKeyword reports whether the cursor sits on INDEX or KEY.
func (p *Parser) currentIsIndexKeyword() bool {
	if p.current.Type != lexer.TokenIdentifier {
		return false
	}
	switch strings.ToUpper(p.current.Value) {
	case "INDEX", "KEY":
		return true
	default:
		return false
	}
}

// handleTableConstraintIndex reads MySQL's table-level `KEY`/`INDEX (cols)`.
//
// Assigning ast.UniqueConstraint here is not a representation difference: a
// plain KEY is an ordinary non-unique index, and modelling it as a uniqueness
// guarantee makes Ptah converge to a schema stricter than the DDL it was given,
// report it in sync, and reject duplicate values the author allowed
// (stokaro/ptah#2713).
func (p *Parser) handleTableConstraintIndex(constraint *ast.ConstraintNode) {
	p.advance()
	p.skipWhitespace()
	// The optional index name, in every spelling the engine writing this DDL
	// allows. Reading only a bare identifier refused `INDEX "idx_b" (b)`, which
	// CockroachDB accepts: the quoted name was left in front of the column
	// list, and the reader answered `expected Operator, got String`
	// (stokaro/ptah#3328).
	if p.currentStartsIdentifier() {
		name, err := p.expectIdentifier()
		// The guard above is expectIdentifier's own condition, so this cannot
		// fail; leaving the name empty rather than panicking keeps the element
		// readable as the unnamed index it then is.
		if err == nil {
			constraint.Name = name
		}
		p.skipWhitespace()
	}
	// A plain KEY takes the same optional clause a UNIQUE one does, and reading
	// it here is what stops `KEY k USING HASH (a)` from being a parse error --
	// it reached the column list with USING still in front of it and answered
	// `expected '(' ... got Identifier` for DDL both engines accept.
	p.indexAccessMethod = p.readIndexAccessMethod()
}

func (p *Parser) parseTableColumnList(constraint *ast.ConstraintNode, readColumn func(int) (ast.ConstraintColumn, error)) error {
	// Parse column list for PRIMARY KEY, UNIQUE, FOREIGN KEY
	// CHECK and ASSUME constraints carry expressions instead of column lists.
	if constraint.Type == ast.CheckConstraint || constraint.Type == ast.AssumeConstraint {
		return nil
	}
	if err := p.expect(lexer.TokenOperator, "("); err != nil {
		return fmt.Errorf("%w: %w", errConstraintColumnListMissing, err)
	}

	p.skipWhitespace()

	// Parse column names
	p.localPeriod = false
	for {
		period := constraint.Type == ast.ForeignKeyConstraint && p.readPeriodMarker()
		column, err := readColumn(len(constraint.Columns))
		if err != nil {
			return err
		}
		constraint.Columns = append(constraint.Columns, column.Name)
		constraint.ColumnParts = append(constraint.ColumnParts, column)

		p.skipWhitespace()
		if period {
			p.localPeriod = true
			if err := p.refuseKeyTail(errPeriodNotLast); err != nil {
				return err
			}
		}
		if constraint.Type == ast.PrimaryKeyConstraint || constraint.Type == ast.UniqueConstraint {
			if p.readWithoutOverlaps() {
				constraint.WithoutOverlaps = true
				if err := p.refuseKeyTail(errWithoutOverlapsNotLast); err != nil {
					return err
				}
			}
		}

		if p.current.MatchOperatorValue(",") {
			p.advance()
			p.skipWhitespace()
			continue
		}

		if p.current.MatchOperatorValue(")") {
			break
		}

		return ptaherr.At(p.current.Start, fmt.Errorf("expected ',' or ')' in column list"))
	}

	if err := p.expect(lexer.TokenOperator, ")"); err != nil {
		return err
	}

	return nil
}

func (p *Parser) handleTableConstraintInclude(constraint *ast.ConstraintNode) error {
	if constraint.Type != ast.PrimaryKeyConstraint && constraint.Type != ast.UniqueConstraint {
		return nil
	}
	p.skipWhitespace()
	if !p.current.MatchIdentifierValue("INCLUDE") {
		return nil
	}
	p.advance()
	p.skipWhitespace()
	if err := p.expect(lexer.TokenOperator, "("); err != nil {
		return fmt.Errorf("expected '(' after table constraint INCLUDE: %w", err)
	}
	p.skipWhitespace()
	for {
		column, err := p.expectIdentifier()
		if err != nil {
			return fmt.Errorf("expected table constraint INCLUDE column name: %w", err)
		}
		constraint.IncludeColumns = append(constraint.IncludeColumns, column)
		p.skipWhitespace()
		if p.current.MatchOperatorValue(",") {
			p.advance()
			p.skipWhitespace()
			continue
		}
		if p.current.MatchOperatorValue(")") {
			break
		}
		return ptaherr.At(p.current.Start, fmt.Errorf("expected ',' or ')' in table constraint INCLUDE list"))
	}
	return p.expect(lexer.TokenOperator, ")")
}

// parseConstraintColumn reads one column of a key, the one at position in it.
func (p *Parser) parseConstraintColumn(position int) (ast.ConstraintColumn, error) {
	p.skipWhitespace()
	if p.current.MatchOperatorValue("(") {
		if p.target.grammar.Indexes.KeySharding {
			return p.parseHashGrouping(position)
		}
		return p.parseFunctionalKeyPart()
	}

	if isBareNumberToken(p.current) {
		return ast.ConstraintColumn{}, ptaherr.At(p.current.Start, fmt.Errorf(
			"%w, and %q is a number", errConstraintColumnNotAName, p.current.Value))
	}
	columnName, err := p.expectIdentifier()
	if err != nil {
		return ast.ConstraintColumn{}, fmt.Errorf("expected column name: %w", err)
	}
	column := ast.ConstraintColumn{Name: columnName}

	p.skipWhitespace()
	column.Prefix, err = p.readKeyColumnPrefix()
	if err != nil {
		return ast.ConstraintColumn{}, err
	}

	if err := p.readKeyColumnSharding(columnName, position); err != nil {
		return ast.ConstraintColumn{}, err
	}
	if p.current.MatchIdentifierValue("DESC") {
		column.Desc = true
		p.advance()
		p.skipWhitespace()
	} else if p.current.MatchIdentifierValue("ASC") {
		p.advance()
		p.skipWhitespace()
	}

	return column, nil
}

// readKeyColumnPrefix consumes a prefix length after a named key part.
func (p *Parser) readKeyColumnPrefix() (string, error) {
	if !p.current.MatchOperatorValue("(") {
		return "", nil
	}
	p.advance()
	p.skipWhitespace()
	if p.target.grammar.Keys.Options && !isBareNumberToken(p.current) {
		return "", ptaherr.At(p.current.Start, fmt.Errorf("expected a positive column prefix length"))
	}
	prefix, err := p.expectIdentifier()
	if err != nil {
		return "", fmt.Errorf("expected column prefix length: %w", err)
	}
	if p.target.grammar.Keys.Options {
		size, err := strconv.ParseUint(prefix, 10, 64)
		if err != nil || size == 0 {
			return "", fmt.Errorf("column prefix length must be a positive integer, got %q", prefix)
		}
		prefix = strconv.FormatUint(size, 10)
	}
	p.skipWhitespace()
	if err := p.expect(lexer.TokenOperator, ")"); err != nil {
		return "", fmt.Errorf("expected ')' after column prefix length: %w", err)
	}
	p.skipWhitespace()
	return prefix, nil
}

// readKeyColumnSharding reads HASH or a direction after a key's column on a
// dialect that splits the table by it, where position is the place of the
// column in the key. YugabyteDB hashes the first column of a primary key and
// orders the others unless told otherwise, and a hash serves no range or order.
// The model has no place for the word on a key, as it has on a key of CREATE
// INDEX, so a word that says what the server does anyway is read, and any other
// is refused: read without its ASC, PRIMARY KEY (id ASC) builds another table.
func (p *Parser) readKeyColumnSharding(column string, position int) error {
	if !p.target.grammar.Indexes.KeySharding {
		return nil
	}
	implied, others := "HASH", []string{"ASC", "DESC"}
	if position > 0 {
		implied, others = "ASC", []string{"HASH", "DESC"}
	}
	if p.current.MatchIdentifierValue(implied) {
		p.advance()
		p.skipWhitespace()
		return nil
	}
	for _, word := range others {
		if p.current.MatchIdentifierValue(word) {
			return ptaherr.At(p.current.Start, fmt.Errorf("%w: %s after the key column %s decides how %s splits the table, "+
				"and Ptah reads it on a key of CREATE INDEX alone; leave it out for the server's default, "+
				"a hash of the first column and an ascending order of the others",
				ptaherr.ErrUnsupportedFeature, word, column, p.dialect))
		}
	}
	return nil
}

// readTableElementKind reads the keyword that opens a table element and hands
// the rest of it to the handler for that kind.
//
// It answers whether the element turned out to be an index rather than a
// constraint, and the access method an index carries: empty for a plain
// KEY/INDEX, and the introducing keyword itself -- SPATIAL or FULLTEXT -- for
// one that names a method.
func (p *Parser) readTableElementKind(constraint *ast.ConstraintNode) (bool, string, error) {
	constraintType := strings.ToUpper(p.current.Value)
	switch constraintType {
	case "PRIMARY":
		return false, "", p.handleTableConstraintPrimaryKey(constraint)
	case "UNIQUE":
		return false, "", p.handleTableConstraintUnique(constraint)
	case "FOREIGN":
		return false, "", p.handleTableConstraintForeignKey(constraint)
	case "CHECK":
		p.handleTableConstraintCheck(constraint)
		return false, "", nil
	case "ASSUME":
		return false, "", p.handleTableConstraintAssume(constraint)
	case "SPATIAL", "FULLTEXT":
		return true, constraintType, p.handleTableConstraintTypedIndex(constraint)
	case "INDEX", "KEY":
		p.handleTableConstraintIndex(constraint)
		return true, "", nil
	default:
		return false, "", ptaherr.At(p.current.Start, fmt.Errorf(
			"unsupported constraint type: %s", constraintType))
	}
}

// uniqueCarriesAccessMethod reports whether a table-body UNIQUE asked for an
// access method, which is another thing a schemamodel.Constraint cannot hold.
//
// It is the same promotion a prefix length and a direction already take
// (stokaro/ptah#2770): the element becomes the unique INDEX the server builds,
// where ast.IndexNode.Type has somewhere to keep the method. Dropping it
// instead was visible on MariaDB, which records and prints back the HASH a
// constraint had nowhere to carry (stokaro/ptah#2825).
func (p *Parser) uniqueCarriesAccessMethod(constraint *ast.ConstraintNode) bool {
	return constraint.Type == ast.UniqueConstraint && p.indexAccessMethod != ""
}

// uniqueCarriesIndexOptions reports whether a table-body UNIQUE carries a
// COMMENT or is invisible, which a schemamodel.Constraint cannot hold either.
// It takes the promotion [Parser.uniqueCarriesAccessMethod] takes: MySQL
// 8.4.11 and MariaDB 11.8.9 build a UNIQUE key as an index and keep both in
// STATISTICS.
func (p *Parser) uniqueCarriesIndexOptions(constraint *ast.ConstraintNode) bool {
	return constraint.Type == ast.UniqueConstraint && p.keyOptions.carriesIndexOptions()
}

// isFunctionalUnique reports whether a table element is a UNIQUE KEY carrying a
// functional key part, which is read as a unique INDEX rather than refused.
//
// It is what the server builds. Measured on MySQL 26.7,
// `UNIQUE KEY u ((a + 1))` yields one index named `u` with `NON_UNIQUE=0`, a
// null `COLUMN_NAME` and the expression in `EXPRESSION` -- an index with an
// expression key part and a uniqueness guarantee, which is exactly
// ast.IndexNode with Unique set. A schemamodel.Constraint holds column names
// and has nowhere for an expression, which is why carrying it there rendered
// `CONSTRAINT u UNIQUE (“)` and why stokaro/ptah#2795 refused it instead.
//
// A PRIMARY KEY is not promoted and stays refused: MySQL answers
// `ERROR 3756 The primary key cannot be a functional index`, so there is
// nothing to carry it to.
//
// The dialect is not asked here because parseFunctionalKeyPart has asked
// already -- only MySQL reaches this with an expression at all.
func isFunctionalUnique(constraint *ast.ConstraintNode) bool {
	if constraint.Type != ast.UniqueConstraint {
		return false
	}
	for _, column := range constraint.ColumnParts {
		if column.Expr != "" || column.Prefix != "" || column.Desc {
			return true
		}
	}
	return false
}

// refuseFunctionalConstraintPart rejects a functional key part on a table
// element that is a constraint rather than an index.
//
// Two different reasons meet here, and the message says which one applies.
//
// A PRIMARY KEY is the engine's own refusal: MySQL accepts `KEY ((a + 1))` and
// `UNIQUE KEY u ((a + 1))` and answers `ERROR 3756 (HY000): The primary key
// cannot be a functional index` -- measured on 8.4 -- so a reader that
// generalized from the accepting rows would take a table the engine it was
// written for cannot create.
//
// A UNIQUE is Ptah's: a table-body UNIQUE becomes a schemamodel.Constraint,
// which carries column names and has nowhere to keep an expression. Accepting
// it rendered `CONSTRAINT u UNIQUE (“)` -- the expression gone and an empty
// identifier in its place, which no engine takes. Refusing loudly is the
// policy's answer for a construct Ptah cannot yet model, and carrying it
// through as a unique index is stokaro/ptah#2793.
func refuseFunctionalConstraintPart(constraint *ast.ConstraintNode) error {
	expression := ""
	for _, column := range constraint.ColumnParts {
		if column.Expr != "" {
			expression = column.Expr
			break
		}
	}
	if expression == "" {
		return nil
	}
	if constraint.Type == ast.PrimaryKeyConstraint {
		return fmt.Errorf(
			"a PRIMARY KEY cannot be a functional index: the key part (%s) is an expression",
			expression)
	}
	return fmt.Errorf(
		"a functional key part is not carried on a %s: the part (%s) is an expression, "+
			"and only an index keeps one",
		describeConstraintKind(constraint.Type), expression)
}

// describeConstraintKind names a constraint in the refusal above.
func describeConstraintKind(kind ast.ConstraintType) string {
	if kind == ast.UniqueConstraint {
		return "UNIQUE constraint"
	}
	return "table constraint"
}

// parseFunctionalKeyPart reads MySQL's functional key part -- an expression
// written where a key part's column name goes, as in `KEY k ((a + 1))`.
//
// Only MySQL has them, and the dialect decides here rather than later: MariaDB
// 11.8 answers `ERROR 1064` to every spelling, named or unnamed, in an ordinary
// key and in a unique one alike, so a reader that accepted the syntax for it
// would take a document that engine cannot run.
//
// A reader with no dialect also refuses. The syntax is unambiguous, but a
// dialect-neutral document is one meant to render anywhere, and this renders on
// one engine.
func (p *Parser) parseFunctionalKeyPart() (ast.ConstraintColumn, error) {
	if !p.target.grammar.Keys.FunctionalParts {
		return ast.ConstraintColumn{}, ptaherr.At(p.current.Start, fmt.Errorf(
			"a functional key part is MySQL's alone; %s has no such syntax", describeFunctionalKeyDialect(p.dialect)))
	}
	expression, err := p.collectParenthesizedBody("functional key part")
	if err != nil {
		return ast.ConstraintColumn{}, err
	}
	if expression == "" {
		return ast.ConstraintColumn{}, ptaherr.At(p.current.Start, fmt.Errorf(
			"a functional key part declares no expression"))
	}
	column := ast.ConstraintColumn{Expr: expression}

	p.skipWhitespace()
	if p.current.MatchIdentifierValue("DESC") {
		column.Desc = true
		p.advance()
		p.skipWhitespace()
	} else if p.current.MatchIdentifierValue("ASC") {
		p.advance()
		p.skipWhitespace()
	}
	return column, nil
}

// describeFunctionalKeyDialect names the target in the refusal above, so the
// message says which engine is being written for rather than only that the
// syntax was rejected.
func describeFunctionalKeyDialect(dialect string) string {
	if dialect == "" {
		return "a dialect-neutral document"
	}
	return dialect
}

func (p *Parser) handleTableForeignKey(constraint *ast.ConstraintNode) error {
	if constraint.Type != ast.ForeignKeyConstraint {
		return nil
	}
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "REFERENCES"); err != nil {
		return fmt.Errorf("expected REFERENCES after FOREIGN KEY: %w", err)
	}

	at := p.current.Start
	fkRef, err := p.parseForeignKeyReference(constraint.Columns, &constraint.Facets)
	if err != nil {
		return err
	}
	if err := p.checkPeriodSides(fkRef, at); err != nil {
		return err
	}
	constraint.Reference = fkRef
	return nil
}

func (p *Parser) handleTableCheck(constraint *ast.ConstraintNode) error {
	if constraint.Type != ast.CheckConstraint && constraint.Type != ast.AssumeConstraint {
		return nil
	}
	if p.target.grammar.Constraints.BareCheck {
		expr, err := p.parseBareCheckCondition()
		if err != nil {
			return err
		}
		constraint.Expression = expr
		return nil
	}
	expr, err := p.parseCheckExpressionOnPath()
	if err != nil {
		return err
	}
	constraint.Expression = expr
	return nil
}

// parseBareCheckCondition reads a table CHECK's condition on an engine whose
// grammar takes one without parentheses: ClickHouse prints
// `CONSTRAINT c CHECK v > 0` and, on 24.10, `CHECK (v + w) > 1`. The
// condition runs to the end of the table element, a comma or the closing
// parenthesis of the table body at its own depth. A condition that one pair
// of parentheses encloses whole reads as parseCheckExpression reads it, so
// `CHECK (v > 0)` and `CHECK v > 0` are one condition.
//
// The condition holds no line comment, as [Parser.captureExpression] reads
// it: written back as `CHECK (v > 0 -- note)`, the comment would take the
// closing parenthesis with it.
func (p *Parser) parseBareCheckCondition() (string, error) {
	tokens, start, err := p.captureTokens(p.endsBareCheck, "CHECK condition")
	if err != nil {
		return "", err
	}
	if inner, ok := enclosedWhole(tokens); ok {
		tokens = inner
	}
	condition := lexer.SourceText(tokens)
	if condition == "" {
		return "", ptaherr.At(start, errors.New("expected a condition after CHECK or ASSUME"))
	}
	return condition, nil
}

// endsBareCheck reports whether the current token ends a bare CHECK condition
// at the condition's depth: a comma before the next table element, a
// semicolon, or the end of the input. The closing parenthesis of the table
// body ends it too, which captureExpression sees as a parenthesis it did not
// open.
func (p *Parser) endsBareCheck() bool {
	return p.current.Type == lexer.TokenEOF || p.current.Type == lexer.TokenSemicolon ||
		p.current.MatchOperatorValue(",")
}

// alterIndexKind names an index in the ALTER refusal. A plain index has no
// access method, and joining the empty string onto " INDEX" spelled the refusal
// "ADD  INDEX", with two spaces.
func alterIndexKind(method string) string {
	if method == "" {
		return "INDEX"
	}
	return strings.ToUpper(method) + " INDEX"
}

// indexPartsFromConstraintColumns carries a table-level index's per-column
// attributes across from the constraint shape the column-list parser fills.
//
// The two structs describe the same thing for an index declared in a column
// list. ast.IndexPart still carries more than this syntax produces -- an
// operator class and a NULLS ordering -- but the expression is no longer among
// them: MySQL's functional key part, `KEY k ((a + 1))`, arrives here as a
// ConstraintColumn with Expr set and Name empty (stokaro/ptah#2758).
func indexPartsFromConstraintColumns(columns []ast.ConstraintColumn) []ast.IndexPart {
	if len(columns) == 0 {
		return nil
	}
	parts := make([]ast.IndexPart, 0, len(columns))
	for _, column := range columns {
		parts = append(parts, ast.IndexPart{
			Name:   column.Name,
			Expr:   column.Expr,
			Prefix: column.Prefix,
			Desc:   column.Desc,
		})
	}
	return parts
}

// addTableConstraintOrIndex routes what parseTableConstraint read.
//
// A constraint alone and an index alone are the two ordinary answers. Both are
// non-nil for one element: a FOREIGN KEY carrying the MySQL family's optional
// name, which declares the index that backs it as well as the key itself. The
// index is added first, so the declared order matches the order the engine
// reports -- the backing index exists to serve the key.
func addTableConstraintOrIndex(table *ast.CreateTableNode, constraint *ast.ConstraintNode, index *ast.IndexNode) {
	if index != nil {
		index.Table = table.Name
		table.AddIndex(index)
	}
	if constraint != nil {
		table.AddConstraint(constraint)
	}
}

// parseTableConstraint parses one table-level element from the column list.
//
// It returns EITHER a constraint or an index, never both, because MySQL spells
// two different things in the same position: `UNIQUE (a)` is a guarantee about
// the data and `KEY (a)` is an access path. Returning both as
// ast.UniqueConstraint makes a plain KEY a uniqueness promise nobody made
// (stokaro/ptah#2713, stokaro/ptah#2711).
//
// The index is built at the end rather than in the keyword handler because the
// name, the column list and the access method are parsed by the same code for
// both shapes; only the node they land in differs.
func (p *Parser) parseTableConstraint() (*ast.ConstraintNode, *ast.IndexNode, error) {
	p.skipWhitespace()

	constraint := &ast.ConstraintNode{}

	// Check for CONSTRAINT name
	if err := p.handleTableConstraintName(constraint); err != nil {
		return nil, nil, err
	}

	if p.addingConstraint && p.current.MatchIdentifierValue("NOT") && p.takesAddNotNull() {
		return nil, nil, p.readAddedNotNull(constraint.Name)
	}
	if !p.addingConstraint && p.current.MatchIdentifierValue("NOT") && p.takesTableNotNull() {
		return nil, nil, p.readTableNotNull(constraint.Name)
	}
	return p.parseConstraintAfterName(constraint)
}

// parseConstraintAfterName parses a table element from the word after its optional
// CONSTRAINT name.
func (p *Parser) parseConstraintAfterName(constraint *ast.ConstraintNode) (*ast.ConstraintNode, *ast.IndexNode, error) {
	// Parse constraint type
	if p.current.Type != lexer.TokenIdentifier {
		return nil, nil, ptaherr.At(p.current.Start, fmt.Errorf("expected constraint type, got %s", p.current.Type))
	}

	p.keyOptions = keyOptions{}
	p.definitions++
	isIndex, indexMethod, err := p.readTableElementKind(constraint)
	if err != nil {
		return nil, nil, err
	}

	p.skipWhitespace()
	if !isIndex && p.opensKeyUsingIndex(constraint) {
		return p.parseKeyUsingIndex(constraint)
	}
	if constraint.Type == ast.UniqueConstraint {
		constraint.NullsDistinct, err = p.parseNullsDistinctClause()
		if err != nil {
			return nil, nil, err
		}
		p.skipWhitespace()
	}

	// Parse column list for PRIMARY KEY, UNIQUE, FOREIGN KEY
	err = p.parseTableColumnList(constraint, p.parseConstraintColumn)
	if err != nil {
		return nil, nil, err
	}
	// Before the unique-index decision below, which reads the access method a
	// USING clause after the parts asks for.
	optionKind := tableElementKind(constraint)
	if isIndex {
		optionKind = indexElement
	}
	if err := p.readTableElementOptions(constraint, optionKind, indexMethod); err != nil {
		return nil, nil, err
	}

	// Only a real constraint is asked. ast.PrimaryKeyConstraint is the zero
	// value of ConstraintType, and the KEY/INDEX branch never sets a type, so
	// asking every element would refuse an ordinary functional key as though it
	// were a primary one.
	uniqueIndex := false
	if !isIndex {
		if isFunctionalUnique(constraint) || p.uniqueCarriesAccessMethod(constraint) ||
			p.uniqueCarriesIndexOptions(constraint) {
			isIndex, uniqueIndex = true, true
		} else if err := refuseFunctionalConstraintPart(constraint); err != nil {
			return nil, nil, err
		}
	}

	kind := tableElementKind(constraint)
	if isIndex {
		kind = indexElement
	}
	if err := p.refuseKeyIndexClause(kind); err != nil {
		return nil, nil, err
	}

	if err := p.readConstraintClauses(constraint, kind); err != nil {
		return nil, nil, err
	}

	if isIndex {
		return nil, p.tableIndex(constraint, indexMethod, uniqueIndex), nil
	}

	return constraint, p.foreignKeyBackingIndex(constraint), nil
}

// tableIndex builds the index a key element of a table body declares, from
// the columns read into constraint and the options read since.
func (p *Parser) tableIndex(constraint *ast.ConstraintNode, indexMethod string, unique bool) *ast.IndexNode {
	index := &ast.IndexNode{
		Name:    constraint.Name,
		Columns: constraint.Columns,
		// The per-column attributes travel too. parseConstraintColumn
		// already reads MySQL's prefix length and DESC into
		// ast.ConstraintColumn, and dropping them here would keep the index
		// but silently flatten `KEY k (name(7) DESC)` into `KEY k (name)` --
		// a different index that applies cleanly.
		Parts: indexPartsFromConstraintColumns(constraint.ColumnParts),
		// A prefix kind and an access method never meet on one index --
		// SPATIAL and FULLTEXT take no USING clause -- so one field holds
		// whichever the element asked for. mysqlindex reads both questions
		// out of it.
		Type:      cmp.Or(indexMethod, p.indexAccessMethod),
		Unique:    unique,
		Comment:   p.keyOptions.comment,
		Invisible: p.keyOptions.invisible,
	}
	p.keyOptions.hold(&index.Facets, "index "+index.Name)
	return index
}

// opensKeyUsingIndex reports whether a PRIMARY KEY or UNIQUE element names an
// existing index where its column list would open: `UNIQUE USING INDEX i`.
func (p *Parser) opensKeyUsingIndex(constraint *ast.ConstraintNode) bool {
	if constraint.Type != ast.PrimaryKeyConstraint && constraint.Type != ast.UniqueConstraint {
		return false
	}
	return p.current.MatchIdentifierValue("USING") && p.nextIsWord("INDEX")
}

// parseKeyUsingIndex reads the rest of PostgreSQL's `ADD [CONSTRAINT name]
// {UNIQUE | PRIMARY KEY} USING INDEX index`: the index, unqualified, and the
// deferral clauses. The key's columns are the index's, so none are read; the
// reader of the schema takes them from the index; see
// [ast.ConstraintNode.UsingIndex].
//
// PostgreSQL 18.6 takes the clause in ALTER TABLE ... ADD alone and answers
// `cannot use an existing index in CREATE TABLE` in a table body. It takes no
// INCLUDE, NULLS or WITH clause beside it, since those are the index's, and
// answers a qualified index name with a syntax error: the index is in the
// table's schema. A dialect whose grammar lacks the clause refuses it.
func (p *Parser) parseKeyUsingIndex(constraint *ast.ConstraintNode) (*ast.ConstraintNode, *ast.IndexNode, error) {
	kind := tableElementKind(constraint)
	start := p.current.Start
	if !p.addingConstraint {
		return nil, nil, ptaherr.At(start, fmt.Errorf(
			"%s USING INDEX: an existing index becomes a key only in ALTER TABLE ... ADD, "+
				"and PostgreSQL 18.6 answers `cannot use an existing index in CREATE TABLE`", kind))
	}
	if p.target.known && !p.target.grammar.AlterTable.KeyUsingIndex {
		return nil, nil, ptaherr.At(start, fmt.Errorf(
			"%s USING INDEX: a key made of an existing index is PostgreSQL's clause, "+
				"which the %s dialect does not take; list the key's columns", kind, p.dialect))
	}
	p.advance()
	p.skipWhitespace()
	p.advance()
	p.skipWhitespace()
	name, err := p.expectIdentifier()
	if err != nil {
		return nil, nil, fmt.Errorf("expected an index name after %s USING INDEX: %w", kind, err)
	}
	p.skipWhitespace()
	if p.current.MatchOperatorValue(".") {
		return nil, nil, ptaherr.At(p.current.Start, fmt.Errorf(
			"%s USING INDEX: the index is named without its schema, since it is in the table's, "+
				"and PostgreSQL 18.6 answers a qualified name with a syntax error", kind))
	}
	constraint.UsingIndex = name
	if err := p.readConstraintTail(constraint, kind); err != nil {
		return nil, nil, err
	}
	return constraint, nil, nil
}
