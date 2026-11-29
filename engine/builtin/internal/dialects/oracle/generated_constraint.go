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
		condition := strings.TrimSpace(op.CheckExpression)
		deferral, timing := checkDeferral(op)
		r.writeGeneratedConstraintDrop(table, generatedConstraintMatch{
			kind: "C",
			// SEARCH_CONDITION_VC keeps the spaces written around the
			// condition, and the read trims them.
			predicate: `REGEXP_REPLACE(c.search_condition_vc, '^\s+|\s+$') = ` + escapeStringLiteral(condition) +
				"\n    AND " + timing,
			described: deferral + " CHECK constraint with a server-generated name and the condition " + condition,
		})
	case op.ForeignKey && len(op.Columns) > 0:
		columns := make([]string, len(op.Columns))
		for i, column := range op.Columns {
			columns[i] = `"` + storedIdentifier(column) + `"`
		}
		r.writeGeneratedConstraintDrop(table, generatedConstraintMatch{
			kind: "R",
			// A stored name holds no double quote, so the quoted list
			// separates its names whatever they hold.
			predicate: `(SELECT LISTAGG('"' || cc.column_name || '"', ',') WITHIN GROUP (ORDER BY cc.position)` +
				` FROM all_cons_columns cc WHERE cc.owner = c.owner AND cc.constraint_name = c.constraint_name) = ` +
				escapeStringLiteral(strings.Join(columns, ",")),
			described: "FOREIGN KEY constraint with a server-generated name on the columns " +
				strings.Join(escapeIdentifierList(op.Columns), ", "),
		})
	default:
		return false
	}
	return true
}

// checkDeferral answers the deferral of the CHECK op removes, as words for an
// error and as the condition on ALL_CONSTRAINTS that selects it.
//
// A plan that changes only a CHECK's deferral adds the new CHECK before it
// drops the old one, and both hold the condition. Unnamed, the server names
// both, so the condition alone finds two and the block refuses the drop. The
// comparator pairs a CHECK whose condition and deferral both match, so the
// deferral tells the two apart. Oracle reports DEFERRED as IMMEDIATE for a
// CHECK that is not deferrable, so DEFERRABLE alone selects one of those.
func checkDeferral(op *ast.DropConstraintOperation) (words, predicate string) {
	if !op.Deferrable {
		return "NOT DEFERRABLE", "c.deferrable = 'NOT DEFERRABLE'"
	}
	timing := "IMMEDIATE"
	if strings.EqualFold(op.Initially, "deferred") {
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
	described string
}

// writeGeneratedConstraintDrop writes the block that finds the constraint
// match describes on table and drops it by the name it finds.
//
// It reads ALL_CONSTRAINTS of the schema the statement resolves table in: the
// one it names, or the session's current schema, where an unqualified ALTER
// TABLE finds it. USER_CONSTRAINTS would read the connected user's schema,
// which is another one after ALTER SESSION SET CURRENT_SCHEMA.
func (r *Renderer) writeGeneratedConstraintDrop(table string, match generatedConstraintMatch) {
	owner := "SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')"
	parts := splitQualifiedIdentifier(table)
	if len(parts) > 1 {
		owner = escapeStringLiteral(storedIdentifier(parts[len(parts)-2]))
	}
	subject := "table " + storedQualifiedName(table) + " has "
	r.w.WriteLine("DECLARE")
	r.w.WriteLine("  generated_name VARCHAR2(128);")
	r.w.WriteLine("BEGIN")
	r.w.WriteLine("  SELECT c.constraint_name INTO generated_name")
	r.w.WriteLine("  FROM all_constraints c")
	r.w.WriteLine("  WHERE c.owner = " + owner)
	r.w.WriteLine("    AND c.table_name = " + escapeStringLiteral(storedIdentifier(tableLeafName(table))))
	r.w.WriteLine("    AND c.constraint_type = '" + match.kind + "'")
	r.w.WriteLine("    AND c.generated = 'GENERATED NAME'")
	r.w.WriteLine("    AND " + match.predicate + ";")
	r.w.WriteLine("  EXECUTE IMMEDIATE " +
		escapeStringLiteral("ALTER TABLE "+escapeQualifiedIdentifier(table)+` DROP CONSTRAINT "`) +
		` || generated_name || '"';`)
	r.w.WriteLine("EXCEPTION")
	r.w.WriteLine("  WHEN NO_DATA_FOUND THEN")
	r.w.WriteLine("    RAISE_APPLICATION_ERROR(-20001, " + escapeStringLiteral(subject+"no "+match.described) + ");")
	r.w.WriteLine("  WHEN TOO_MANY_ROWS THEN")
	r.w.WriteLine("    RAISE_APPLICATION_ERROR(-20001, " +
		escapeStringLiteral(subject+"more than one "+match.described+"; drop the one to remove by its name") + ");")
	r.w.WriteLine("END;")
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
