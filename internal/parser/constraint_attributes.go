package parser

import (
	"fmt"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/lexer"
)

// Deferral timings as the model spells them.
const (
	initiallyDeferred  = "deferred"
	initiallyImmediate = "immediate"
)

// deferral is what the `[NOT] DEFERRABLE` and `INITIALLY DEFERRED | IMMEDIATE`
// clauses after one constraint said. The zero value is a constraint that
// wrote neither.
type deferral struct {
	// deferrable is DEFERRABLE, written or implied: PostgreSQL makes a key
	// that is INITIALLY DEFERRED deferrable without the word.
	deferrable bool
	// initially is the timing written, empty when none was.
	initially string
	// start is where the first clause began, for the messages below.
	start int
	// notDeferrable is NOT DEFERRABLE, written.
	notDeferrable bool
	// timingWritten is the INITIALLY timing as written. initially drops it for
	// a constraint that is not deferrable, which is right for a new constraint
	// and wrong for ALTER CONSTRAINT, where a lone INITIALLY IMMEDIATE changes
	// the timing of a constraint the clause does not describe.
	timingWritten string
	// written is whether any clause was.
	written bool
	// grammar is how the dialect the clauses were read with reads them.
	grammar descriptor.Deferral
}

// defersChecks reports whether the constraint may have its check put off to
// the end of the transaction. NOT DEFERRABLE and INITIALLY IMMEDIATE only say
// what a constraint is without them.
func (d deferral) defersChecks() bool {
	return d.deferrable
}

// parseDeferral reads the deferral clauses at the cursor, in any order, the way
// PostgreSQL 18.6 reads them: it refuses DEFERRABLE beside NOT DEFERRABLE,
// INITIALLY DEFERRED beside INITIALLY IMMEDIATE, and INITIALLY DEFERRED beside
// NOT DEFERRABLE, and reads INITIALLY DEFERRED alone as deferrable. It leaves
// the cursor where it is when no clause is there.
//
// An engine that has none refuses every clause, NOT DEFERRABLE included: MySQL
// 8.4 and MariaDB 11.8 answer ERROR 1064, and CockroachDB v26.3.2 answers
// `unimplemented: this syntax` or a syntax error. SQLite 3.51 refuses an
// INITIALLY that no DEFERRABLE comes before. The dialect's descriptor states
// each refusal; see [descriptor.Deferral].
//
// A CREATE or ADD may interleave enforcement and validation with deferral.
// ALTER CONSTRAINT supplies no attribute reader because it only sets timing.
func (p *Parser) parseDeferral(attribute func() error) (deferral, error) {
	result := deferral{grammar: p.target.grammar.Constraints.Deferral}
	for {
		p.skipWhitespace()
		start := p.current.Start
		switch {
		case attribute != nil && p.current.Type == lexer.TokenIdentifier && p.isColumnAttribute(strings.ToUpper(p.current.Value)):
			if err := attribute(); err != nil {
				return deferral{}, err
			}
			continue
		case p.current.MatchIdentifierValue("DEFERRABLE"):
			p.advance()
			result.deferrable = true
		case p.current.MatchIdentifierValue("NOT") && p.nextIsDeferrable():
			p.advance()
			p.skipWhitespace()
			p.advance()
			result.notDeferrable = true
		case p.current.MatchIdentifierValue("INITIALLY"):
			timing, err := p.parseInitially(result)
			if err != nil {
				return deferral{}, err
			}
			result.initially = timing
			result.timingWritten = timing
		default:
			if !result.written {
				return result, nil
			}
			return result, result.validate()
		}
		if !result.written {
			result.written, result.start = true, start
		}
		if refusal := result.grammar.Refusal; refusal != "" {
			return deferral{}, ptaherr.At(result.start, fmt.Errorf("deferral clause: %s", refusal))
		}
	}
}

// nextIsDeferrable reports whether the word after the cursor is DEFERRABLE.
func (p *Parser) nextIsDeferrable() bool {
	next := p.peekSignificantToken()
	return next.Type == lexer.TokenIdentifier && strings.EqualFold(next.Value, "DEFERRABLE")
}

// parseInitially reads `INITIALLY DEFERRED | IMMEDIATE` and answers the timing.
func (p *Parser) parseInitially(sofar deferral) (string, error) {
	start := p.current.Start
	if refusal := sofar.grammar.LoneInitiallyRefusal; refusal != "" && !sofar.written {
		return "", ptaherr.At(start, fmt.Errorf("INITIALLY: %s", refusal))
	}
	p.advance()
	p.skipWhitespace()
	var timing string
	switch {
	case p.current.MatchIdentifierValue("DEFERRED"):
		timing = initiallyDeferred
	case p.current.MatchIdentifierValue("IMMEDIATE"):
		timing = initiallyImmediate
	default:
		return "", ptaherr.At(p.current.Start, fmt.Errorf("expected DEFERRED or IMMEDIATE after INITIALLY"))
	}
	p.advance()
	if sofar.initially != "" && sofar.initially != timing {
		return "", ptaherr.At(start, fmt.Errorf("INITIALLY: conflicting constraint properties"))
	}
	return timing, nil
}

// validate refuses the combinations PostgreSQL refuses, makes INITIALLY
// DEFERRED deferrable, and drops the timing of a constraint that is not: a
// constraint that cannot defer checks at once, and a renderer reads a timing
// as a deferrable constraint, so `NOT DEFERRABLE INITIALLY IMMEDIATE` kept as a
// timing renders as `DEFERRABLE INITIALLY IMMEDIATE`.
func (d *deferral) validate() error {
	if d.deferrable && d.notDeferrable {
		return ptaherr.At(d.start, fmt.Errorf("deferral clause: conflicting constraint properties"))
	}
	if d.initially == initiallyDeferred {
		if d.notDeferrable {
			return ptaherr.At(d.start, fmt.Errorf(
				"deferral clause: constraint declared INITIALLY DEFERRED must be DEFERRABLE",
			))
		}
		d.deferrable = true
	}
	if !d.deferrable {
		d.initially = ""
	}
	return nil
}

// applyToForeignKey carries the clauses onto the reference they follow.
func (d deferral) applyToForeignKey(reference *ast.ForeignKeyRef) {
	if !d.written || reference == nil {
		return
	}
	reference.Deferrable = d.deferrable
	reference.Initially = d.initially
}

// applyToKey carries the clauses onto the PRIMARY KEY, UNIQUE, EXCLUDE or,
// where the dialect keeps one there, CHECK of kind they follow, and refuses
// them where the dialect takes none there, as SQLite takes a deferral clause
// after a foreign key alone.
func (d deferral) applyToKey(constraint *ast.ConstraintNode, kind string) error {
	switch {
	case !d.written:
		return nil
	case d.grammar.KeyRefusal != "":
		return ptaherr.At(d.start, fmt.Errorf("deferral clause: %s, not after %s", d.grammar.KeyRefusal, kind))
	default:
		constraint.Deferrable = d.deferrable
		constraint.Initially = d.initially
		return nil
	}
}

// refuseOnCheck refuses a deferral clause after a CHECK where the server
// does. PostgreSQL 18.6 answers `CHECK constraints cannot be marked
// DEFERRABLE` and takes NOT DEFERRABLE and INITIALLY IMMEDIATE, which change
// nothing.
func (d deferral) refuseOnCheck() error {
	switch {
	case !d.written:
		return nil
	case d.grammar.KeyRefusal != "":
		return ptaherr.At(d.start, fmt.Errorf("deferral clause: %s, not after %s", d.grammar.KeyRefusal, checkElement))
	case d.defersChecks():
		return ptaherr.At(d.start, fmt.Errorf("deferral clause: CHECK constraints cannot be marked DEFERRABLE"))
	default:
		return nil
	}
}

// The kinds of table element a clause after one is judged by. A table
// constraint is named by its keyword; indexElement is an element read as an
// index, which takes none of these clauses.
const (
	indexElement      = "index"
	primaryKeyElement = "PRIMARY KEY"
	uniqueElement     = "UNIQUE"
	foreignKeyElement = "FOREIGN KEY"
	checkElement      = "CHECK"
	assumeElement     = "ASSUME"
)

// tableElementKind names a table constraint by its keyword.
func tableElementKind(constraint *ast.ConstraintNode) string {
	switch constraint.Type {
	case ast.PrimaryKeyConstraint:
		return primaryKeyElement
	case ast.UniqueConstraint:
		return uniqueElement
	case ast.ForeignKeyConstraint:
		return foreignKeyElement
	case ast.CheckConstraint:
		return checkElement
	case ast.AssumeConstraint:
		return assumeElement
	default:
		return ""
	}
}

// readConstraintClauses reads what may follow a table constraint's key or
// expression, in PostgreSQL's order: INCLUDE, the clauses of the index behind
// a key, REFERENCES, the CHECK expression, and the
// deferral clauses with `[NOT] ENFORCED` and `NOT VALID` on either side of
// them.
func (p *Parser) readConstraintClauses(constraint *ast.ConstraintNode, kind string) error {
	if err := p.handleTableConstraintInclude(constraint); err != nil {
		return err
	}
	if err := p.refuseKeyIndexClause(kind); err != nil {
		return err
	}
	if err := p.handleTableForeignKey(constraint); err != nil {
		return err
	}
	if err := p.handleTableCheck(constraint); err != nil {
		return err
	}
	return p.readConstraintTail(constraint, kind)
}

// readConstraintTail reads what closes a table constraint of every kind: the
// deferral, enforcement and validation clauses in any order.
func (p *Parser) readConstraintTail(constraint *ast.ConstraintNode, kind string) error {
	var enforced enforcement
	clauses, err := p.parseDeferral(func() error {
		return p.readConstraintAttributes(kind, &enforced)
	})
	if err != nil {
		return err
	}
	if err := clauses.applyToTableElement(constraint, kind); err != nil {
		return err
	}
	switch {
	case kind == checkElement:
		constraint.NotEnforced = enforced.notEnforced
	case kind == foreignKeyElement && constraint.Reference != nil:
		constraint.Reference.NotEnforced = enforced.notEnforced
	}
	return nil
}

// applyToTableElement carries the clauses after a table element of kind onto
// it, or refuses them.
func (d deferral) applyToTableElement(constraint *ast.ConstraintNode, kind string) error {
	if !d.written {
		return nil
	}
	switch kind {
	case foreignKeyElement:
		d.applyToForeignKey(constraint.Reference)
		return nil
	case checkElement:
		if d.grammar.Checks {
			return d.applyToKey(constraint, kind)
		}
		return d.refuseOnCheck()
	case primaryKeyElement, uniqueElement:
		return d.applyToKey(constraint, kind)
	default:
		return ptaherr.At(d.start, fmt.Errorf("deferral clause: an index takes none"))
	}
}

// columnClause is the constraint a column definition read last, which a
// deferral clause after it belongs to. The zero value is none that takes one.
type columnClause struct {
	foreignKey bool
	// key is the kind of the constraint for a key or a CHECK the column moved
	// onto the table, empty otherwise.
	key string
	// onTable is whether the key was read as the last table constraint, as a
	// named key and a UNIQUE with a NULLS clause are.
	onTable bool
}

// columnClauses is what a column definition held before one clause was read.
type columnClauses struct {
	foreignKey  *ast.ForeignKeyRef
	unique      bool
	primary     bool
	check       string
	constraints int
}

// snapshotColumnClauses records what column holds. table is nil where the
// column is read outside a CREATE TABLE, as in ALTER TABLE ... ADD COLUMN.
func snapshotColumnClauses(table *ast.CreateTableNode, column *ast.ColumnNode) columnClauses {
	return columnClauses{
		foreignKey:  column.ForeignKey,
		unique:      column.Unique,
		primary:     column.Primary,
		check:       column.Check,
		constraints: tableConstraintCount(table),
	}
}

func tableConstraintCount(table *ast.CreateTableNode) int {
	if table == nil {
		return 0
	}
	return len(table.Constraints)
}

// clauseRead answers which constraint the clause read after b was. A
// named key and a second CHECK the column declares go onto the table, so a new
// table constraint is the one the clause read, of its own kind.
func (b columnClauses) clauseRead(table *ast.CreateTableNode, column *ast.ColumnNode) columnClause {
	switch {
	case column.ForeignKey != b.foreignKey:
		return columnClause{foreignKey: true}
	case column.Primary && !b.primary:
		return columnClause{key: primaryKeyElement}
	case column.Unique && !b.unique:
		return columnClause{key: uniqueElement}
	case tableConstraintCount(table) > b.constraints:
		return columnClause{key: tableElementKind(table.Constraints[len(table.Constraints)-1]), onTable: true}
	case column.Check != b.check:
		return columnClause{key: checkElement}
	default:
		return columnClause{}
	}
}

// parseColumnDeferral reads the deferral clauses in a column definition and
// gives them to the constraint written just before them. PostgreSQL 18.6
// answers `misplaced DEFERRABLE clause` where no key or foreign key comes
// first, as in `a int DEFERRABLE` or `a int NOT NULL DEFERRABLE`.
func (p *Parser) parseColumnDeferral(table *ast.CreateTableNode, column *ast.ColumnNode, last columnClause, enforced *enforcement) error {
	clauses, err := p.parseDeferral(func() error {
		return p.parseColumnAttribute(columnClauseKind(last, last.key == checkElement), enforced)
	})
	if err != nil {
		return err
	}
	// A column's CHECK takes no deferral clause on PostgreSQL: 18.6 answers
	// `misplaced NOT DEFERRABLE clause` even where a table's CHECK takes one,
	// so the one a column moved onto the table is refused as misplaced too.
	// An engine whose table CHECK keeps a deferral clause keeps one after a
	// column's CHECK as well: Oracle Free 23.26 creates `a NUMBER CHECK
	// (a > 0) DEFERRABLE INITIALLY DEFERRED` deferred.
	checks := clauses.grammar.Checks
	switch {
	case last.foreignKey:
		clauses.applyToForeignKey(column.ForeignKey)
		return nil
	case last.onTable && (last.key != checkElement || checks):
		return clauses.applyToTableElement(table.Constraints[len(table.Constraints)-1], last.key)
	case !last.onTable && last.key == checkElement && checks:
		return clauses.liftColumnCheck(table, column)
	case !last.onTable && last.key != "" && last.key != checkElement:
		return clauses.liftColumnKey(table, column, last.key)
	default:
		return ptaherr.At(clauses.start, fmt.Errorf(
			"misplaced deferral clause: it has to follow the column's PRIMARY KEY, UNIQUE or REFERENCES",
		))
	}
}

// refuseKeyIndexClause refuses the clauses PostgreSQL takes for the index
// behind a key, `WITH (storage_parameter = value)` and `USING INDEX TABLESPACE
// name`, by name. The model keeps neither on a key, and PostgreSQL 18.6
// builds the index with them, so reading on would describe another index. An
// kind of any other element is left alone.
func (p *Parser) refuseKeyIndexClause(kind string) error {
	if kind != primaryKeyElement && kind != uniqueElement {
		return nil
	}
	p.skipWhitespace()
	next := p.peekSignificantToken()
	switch {
	case p.current.MatchIdentifierValue("WITH") && next.MatchOperatorValue("("):
		return ptaherr.At(p.current.Start, fmt.Errorf(
			"%s WITH (...): storage parameters of the index behind a key are not read; "+
				"set them with ALTER INDEX ... SET in a migration", kind,
		))
	case p.current.MatchIdentifierValue("USING") && next.MatchIdentifierValue("INDEX"):
		return ptaherr.At(p.current.Start, fmt.Errorf(
			"%s USING INDEX TABLESPACE: the tablespace of the index behind a key is not read; "+
				"move it with ALTER INDEX ... SET TABLESPACE in a migration", kind,
		))
	default:
		return nil
	}
}

// handleColumnUnique reads a column's UNIQUE. With a NULLS [NOT] DISTINCT
// clause it is the table's UNIQUE over the column, which is where the model
// keeps the clause: measured on PostgreSQL 18.6, `a int UNIQUE NULLS NOT
// DISTINCT` and `UNIQUE NULLS NOT DISTINCT (a)` on n1 and n2 both build
// `<table>_a_key` as `UNIQUE NULLS NOT DISTINCT (a)`.
func (p *Parser) handleColumnUnique(table *ast.CreateTableNode, column *ast.ColumnNode) error {
	start := p.current.Start
	p.advance()
	p.skipWhitespace()
	nullsDistinct, err := p.parseNullsDistinctClause()
	if err != nil {
		return err
	}
	constraint := &ast.ConstraintNode{
		Type:          ast.UniqueConstraint,
		Columns:       []string{column.Name},
		NullsDistinct: nullsDistinct,
	}
	if table != nil && p.claimOwnerKeyModifier(constraint) {
		table.AddConstraint(constraint)
		return nil
	}
	if nullsDistinct == nil {
		column.SetUnique()
		return nil
	}
	if table == nil {
		return ptaherr.At(start, fmt.Errorf(
			"UNIQUE NULLS: a column's UNIQUE with a NULLS clause is read as the table's UNIQUE over "+
				"the column, and this column has no table to attach it to; add it with ALTER TABLE ... ADD UNIQUE",
		))
	}
	table.AddConstraint(constraint)
	return nil
}

// liftColumnCheck gives the clauses to a column's own CHECK, on an engine
// whose CHECK keeps them. A CHECK that defers becomes the table's CHECK, which
// is where the model keeps the clause, under the name the column gave it. A
// clause that says what the CHECK is without it changes nothing, and the CHECK
// stays on the column.
func (d deferral) liftColumnCheck(table *ast.CreateTableNode, column *ast.ColumnNode) error {
	constraint := &ast.ConstraintNode{
		Type:        ast.CheckConstraint,
		Name:        column.CheckName,
		Expression:  column.Check,
		NotEnforced: column.CheckNotEnforced,
	}
	if err := d.applyToKey(constraint, checkElement); err != nil || !d.defersChecks() {
		return err
	}
	if table == nil {
		return ptaherr.At(d.start, fmt.Errorf(
			"DEFERRABLE CHECK: a column's deferrable CHECK is read as the table's CHECK, "+
				"and this column has no table to attach it to; add it with ALTER TABLE ... ADD CHECK",
		))
	}
	column.Check, column.CheckName, column.CheckNotEnforced = "", "", false
	table.AddConstraint(constraint)
	return nil
}

// liftColumnKey gives the clauses to a column's own PRIMARY KEY or UNIQUE of
// kind. A key that defers its check becomes the table's key over the column,
// which is where the model keeps the clause: measured on PostgreSQL 18.6,
// `x int UNIQUE DEFERRABLE` and `UNIQUE (x) DEFERRABLE` both build
// `<table>_x_key` as `UNIQUE (x) DEFERRABLE`, and `x int PRIMARY KEY
// DEFERRABLE` builds `<table>_pkey` as `PRIMARY KEY (x) DEFERRABLE`. A clause
// that says what the key is without it changes nothing, and the key stays on
// the column.
func (d deferral) liftColumnKey(table *ast.CreateTableNode, column *ast.ColumnNode, kind string) error {
	constraint := &ast.ConstraintNode{Columns: []string{column.Name}}
	if err := d.applyToKey(constraint, kind); err != nil || !d.defersChecks() {
		return err
	}
	if table == nil {
		return ptaherr.At(d.start, fmt.Errorf(
			"DEFERRABLE %s: a column's deferrable key is read as the table's key over the column, "+
				"and this column has no table to attach it to; add it with ALTER TABLE ... ADD %s",
			kind, kind,
		))
	}
	switch kind {
	case primaryKeyElement:
		constraint.Type = ast.PrimaryKeyConstraint
		column.Primary = false
	default:
		constraint.Type = ast.UniqueConstraint
		column.Unique = false
	}
	table.AddConstraint(constraint)
	return nil
}
