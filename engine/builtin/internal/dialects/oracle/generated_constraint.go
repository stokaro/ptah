package oracle

import (
	"strings"

	"ptah.run/core/ast"
)

// renderDropGeneratedConstraint writes the removal of a constraint whose name
// the server chose, and reports false when op says too little to find it, so
// the caller drops it by that name.
//
// Oracle names an unnamed constraint SYS_C followed by a number it takes from
// the whole database, so the same CREATE TABLE run in two accounts gives the
// same constraint two names. A migration generated from one account and run
// in another fails on the name with ORA-02443, nonexistent constraint, after
// the statements before it have committed. So no statement here names the
// constraint:
//
//   - a primary key is DROP PRIMARY KEY, since a table holds one;
//   - a unique key is DROP UNIQUE over its columns;
//   - a CHECK and a foreign key have no such form, so a PL/SQL block finds the
//     one constraint of that kind on the table whose name the server chose and
//     whose condition and deferral, or whose column list, is the one read, and
//     drops it by the name it finds. When none matches, or more than one does,
//     the block raises an error that names the table and the condition or the
//     columns, and drops nothing.
//
// A NOT NULL constraint never reaches here: the plan removes one with MODIFY
// (column NULL), which finds it by its column.
func (r *Renderer) renderDropGeneratedConstraint(table string, op *ast.DropConstraintOperation) bool {
	escaped := escapeQualifiedIdentifier(table)
	switch {
	case op.PrimaryKey:
		r.w.WriteLinef("ALTER TABLE %s DROP PRIMARY KEY;", escaped)
	case op.Unique && len(op.Columns) > 0:
		r.w.WriteLinef("ALTER TABLE %s DROP UNIQUE (%s);", escaped, strings.Join(escapeIdentifierList(op.Columns), ", "))
	case op.CheckExpression != "":
		r.writeGeneratedConstraintStatement(table, checkMatch(op.CheckExpression, checkTiming{deferrable: op.Deferrable, initially: op.Initially}), dropGeneratedConstraint, heldState(op))
	case op.ForeignKey && len(op.Columns) > 0:
		r.writeGeneratedConstraintStatement(table, foreignKeyMatch(op.Columns), dropGeneratedConstraint, heldState(op))
	default:
		return false
	}
	return true
}

// heldState is the state a drop finds its constraint in: the one the database
// holds it in where the table holds a twin of the same definition, and any
// state otherwise.
func heldState(op *ast.DropConstraintOperation) constraintState {
	if !op.TwinState {
		return constraintState{}
	}
	status, statusWords := "ENABLED", "enabled"
	if op.Disabled {
		status, statusWords = "DISABLED", "disabled"
	}
	validated, validatedWords := "VALIDATED", "validated"
	if op.NotValid {
		validated, validatedWords = "NOT VALIDATED", "not validated"
	}
	return constraintState{
		predicate: "c.status = '" + status + "' AND c.validated = '" + validated + "'",
		words:     " that is " + statusWords + " and " + validatedWords,
	}
}

// validationState is the state a validation finds its constraint in:
// disabled or not validated, so a twin of the same definition the server
// already enforces is not a second match.
func validationState() constraintState {
	return constraintState{
		predicate: "(c.status = 'DISABLED' OR c.validated = 'NOT VALIDATED')",
		words:     " that is disabled or not validated",
	}
}

// constraintState is a condition on the row c that selects a constraint by
// its state, and the words an error uses for it. The zero value selects any
// state.
type constraintState struct {
	predicate string
	words     string
}

// renderValidateGeneratedConstraint writes ENABLE VALIDATE CONSTRAINT for a
// constraint whose name the server chose, and reports false when op says too
// little to find it, so the caller validates it by that name. It finds the
// constraint as [Renderer.renderDropGeneratedConstraint] does, for the same
// reason: the name is not the one another account holds.
func (r *Renderer) renderValidateGeneratedConstraint(table string, op *ast.ValidateConstraintOperation) bool {
	switch {
	case op.CheckExpression != "":
		r.writeGeneratedConstraintStatement(table, checkMatch(op.CheckExpression, checkTiming{deferrable: op.Deferrable, initially: op.Initially}), validateGeneratedConstraint, validationState())
	case op.ForeignKey && len(op.Columns) > 0:
		r.writeGeneratedConstraintStatement(table, foreignKeyMatch(op.Columns), validateGeneratedConstraint, validationState())
	default:
		return false
	}
	return true
}

// checkMatch finds the CHECK with a server-generated name whose condition and
// deferral are the ones given.
func checkMatch(expression string, timing checkTiming) generatedConstraintMatch {
	condition := strings.TrimSpace(expression)
	deferral, predicate := timing.describe()
	described := deferral + " CHECK constraint with a server-generated name and the condition " + condition
	if len(condition) > shortCondition {
		return generatedConstraintMatch{kind: "C", predicate: predicate, longCondition: condition, described: described}
	}
	return generatedConstraintMatch{
		kind: "C",
		// SEARCH_CONDITION_VC keeps the spaces written around the condition,
		// and the read trims them.
		predicate: `REGEXP_REPLACE(c.search_condition_vc, '^\s+|\s+$') = ` + escapeStringLiteral(condition) +
			"\n    AND " + predicate,
		described: described,
	}
}

// shortCondition is the length in bytes up to which a CHECK's condition is
// compared in SQL. SEARCH_CONDITION_VC holds the first 4000 bytes of a
// condition, blanks at its start included, and a SQL literal holds no more. A
// longer condition is compared in PL/SQL with the LONG column, which holds all
// of it.
const shortCondition = 3000

// foreignKeyMatch finds the foreign key with a server-generated name over the
// columns given, in order.
func foreignKeyMatch(names []string) generatedConstraintMatch {
	columns := make([]string, len(names))
	for i, column := range names {
		columns[i] = `"` + storedIdentifier(column) + `"`
	}
	return generatedConstraintMatch{
		kind: "R",
		// A stored name holds no double quote, so the quoted list separates
		// its names whatever they hold.
		predicate: `(SELECT LISTAGG('"' || cc.column_name || '"', ',') WITHIN GROUP (ORDER BY cc.position)` +
			` FROM all_cons_columns cc WHERE cc.owner = c.owner AND cc.constraint_name = c.constraint_name) = ` +
			escapeStringLiteral(strings.Join(columns, ",")),
		described: "FOREIGN KEY constraint with a server-generated name on the columns " +
			strings.Join(escapeIdentifierList(names), ", "),
	}
}

// checkTiming is a CHECK's deferral as the database holds it, with initially
// "deferred" or "immediate".
type checkTiming struct {
	deferrable bool
	initially  string
}

// describe answers the deferral, as words for an error and as the condition
// on ALL_CONSTRAINTS that selects it.
//
// A plan that changes only a CHECK's deferral adds the new CHECK before it
// drops the old one, and both hold the condition. Unnamed, the server names
// both, so the condition alone finds two and the block refuses the drop. The
// comparator pairs a CHECK whose condition and deferral both match, so the
// deferral tells the two apart. Oracle reports DEFERRED as IMMEDIATE for a
// CHECK that is not deferrable, so DEFERRABLE alone selects one of those.
func (t checkTiming) describe() (words, predicate string) {
	if !t.deferrable {
		return "NOT DEFERRABLE", "c.deferrable = 'NOT DEFERRABLE'"
	}
	timing := "IMMEDIATE"
	if strings.EqualFold(t.initially, "deferred") {
		timing = "DEFERRED"
	}
	return "DEFERRABLE INITIALLY " + timing, "c.deferrable = 'DEFERRABLE' AND c.deferred = '" + timing + "'"
}

// generatedConstraintMatch says which constraint a lookup block finds: its
// ALL_CONSTRAINTS.CONSTRAINT_TYPE, the condition on the row c that sets it
// apart from the table's other constraints of that kind, and the words an
// error uses for it.
type generatedConstraintMatch struct {
	kind      string
	predicate string
	// longCondition is a CHECK's condition the predicate leaves out because
	// it is too long for SQL ([shortCondition]).
	longCondition string
	described     string
}

// generatedConstraintAction is what a lookup block does to the constraint it
// finds.
type generatedConstraintAction int

const (
	dropGeneratedConstraint generatedConstraintAction = iota
	validateGeneratedConstraint
)

// clause is the ALTER TABLE clause the block runs on the name it finds.
func (a generatedConstraintAction) clause() string {
	if a == validateGeneratedConstraint {
		return "ENABLE VALIDATE CONSTRAINT"
	}
	return "DROP CONSTRAINT"
}

// advice ends the error a block raises when more than one constraint matches.
func (a generatedConstraintAction) advice() string {
	if a == validateGeneratedConstraint {
		return "validate the one to enable by its name"
	}
	return "drop the one to remove by its name"
}

// writeGeneratedConstraintStatement writes the block that finds the
// constraint match describes on table and runs the action's ALTER TABLE
// clause on the name it finds.
//
// It reads ALL_CONSTRAINTS of the schema the statement resolves table in: the
// one it names, or the session's current schema, where an unqualified ALTER
// TABLE finds it. USER_CONSTRAINTS would read the connected user's schema,
// which is another one after ALTER SESSION SET CURRENT_SCHEMA.
func (r *Renderer) writeGeneratedConstraintStatement(
	table string,
	match generatedConstraintMatch,
	action generatedConstraintAction,
	state constraintState,
) {
	owner := "SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')"
	parts := splitQualifiedIdentifier(table)
	if len(parts) > 1 {
		owner = escapeStringLiteral(storedIdentifier(parts[len(parts)-2]))
	}
	subject := "table " + storedQualifiedName(table) + " has "
	described := match.described + state.words
	r.w.WriteLine("DECLARE")
	r.w.WriteLine("  generated_name VARCHAR2(128);")
	r.w.WriteLine("BEGIN")
	conditions := []string{
		"c.owner = " + owner,
		"c.table_name = " + escapeStringLiteral(storedIdentifier(tableLeafName(table))),
		"c.constraint_type = '" + match.kind + "'",
		"c.generated = 'GENERATED NAME'",
		match.predicate,
	}
	if state.predicate != "" {
		conditions = append(conditions, state.predicate)
	}
	where := "  WHERE " + strings.Join(conditions, "\n    AND ")
	if match.longCondition == "" {
		r.w.WriteLine("  SELECT c.constraint_name INTO generated_name")
		r.w.WriteLine("  FROM all_constraints c")
		r.w.WriteLine(where + ";")
	} else {
		r.writeLongConditionLookup(where, match.longCondition)
	}
	r.w.WriteLine("  EXECUTE IMMEDIATE " +
		escapeStringLiteral("ALTER TABLE "+escapeQualifiedIdentifier(table)+" "+action.clause()+` "`) +
		` || generated_name || '"';`)
	r.w.WriteLine("EXCEPTION")
	r.w.WriteLine("  WHEN NO_DATA_FOUND THEN")
	r.w.WriteLine("    RAISE_APPLICATION_ERROR(-20001, " + escapeStringLiteral(subject+"no "+described) + ");")
	r.w.WriteLine("  WHEN TOO_MANY_ROWS THEN")
	r.w.WriteLine("    RAISE_APPLICATION_ERROR(-20001, " +
		escapeStringLiteral(subject+"more than one "+described+"; "+action.advice()) + ");")
	r.w.WriteLine("END;")
}

// writeLongConditionLookup writes the lookup of a CHECK whose condition is too
// long to compare in SQL: a loop over the rows where selects, which compares
// each whole condition and raises what SELECT INTO raises when none matches or
// more than one does.
func (r *Renderer) writeLongConditionLookup(where, condition string) {
	r.w.WriteLine("  FOR held IN (SELECT c.constraint_name, c.search_condition")
	r.w.WriteLine("  FROM all_constraints c")
	r.w.WriteLine(where + ") LOOP")
	r.w.WriteLine(`    IF REGEXP_REPLACE(held.search_condition, '^\s+|\s+$') = ` + escapeStringLiteral(condition) + " THEN")
	r.w.WriteLine("      IF generated_name IS NOT NULL THEN")
	r.w.WriteLine("        RAISE TOO_MANY_ROWS;")
	r.w.WriteLine("      END IF;")
	r.w.WriteLine("      generated_name := held.constraint_name;")
	r.w.WriteLine("    END IF;")
	r.w.WriteLine("  END LOOP;")
	r.w.WriteLine("  IF generated_name IS NULL THEN")
	r.w.WriteLine("    RAISE NO_DATA_FOUND;")
	r.w.WriteLine("  END IF;")
}

// storedIdentifier is name as the catalog stores it: a quoted name as it is
// written between its quotes, and a bare one folded to upper case, as Oracle
// folds it.
func storedIdentifier(name string) string {
	written := escapeIdentifier(name)
	if quotedOnce(written) {
		return unquoteIdentifier(written)
	}
	return strings.ToUpper(written)
}
