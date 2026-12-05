package schemaprep

import (
	"fmt"
	"strings"

	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/precedence"
)

// RefuseGroupedTuples refuses the first column of database, in the order its
// tables and fields are declared, that [RefuseGroupedTupleColumns] refuses.
// Schema validation calls it, and a plan and a render both validate the
// declaration first.
func RefuseGroupedTuples(dialect string, database schemamodel.Database) error {
	for _, table := range database.Tables {
		var fields []schemamodel.Field
		for _, field := range database.Fields {
			if field.StructName == table.StructName {
				fields = append(fields, field)
			}
		}
		if err := RefuseGroupedTupleColumns(dialect, table.Name, fields); err != nil {
			return err
		}
	}
	return nil
}

// RefuseGroupedTupleColumns refuses the first of fields, the columns of table,
// whose default or computed expression writes a tuple in a group of its own,
// as ((1, 2)), where dialect's descriptor states why
// (descriptor.ColumnGrammar.GroupedTupleRefusal). The error wraps
// schemaext.ErrInvalidValue and names the column and its clause before the
// refusal [precedence.RefuseGroupedTuple] writes. A dialect whose descriptor
// states no reason refuses nothing.
//
// The SQL parser refuses such a default in a SQL file, but an HCL, YAML or Go
// source never meets the parser. Schema validation and the dialect's table
// preparation refuse it here, so every source and every path reads the same
// refusal.
func RefuseGroupedTupleColumns(dialect, table string, fields []schemamodel.Field) error {
	described := describe(dialect)
	if described.groupedTupleRefusal == "" {
		return nil
	}
	lexing := dialectlexer.Options(dialect)
	for _, field := range fields {
		expressions := []struct{ clause, text string }{
			{clause: "DEFAULT", text: field.DefaultExpr},
			{clause: computedClause(field.GeneratedKind), text: field.GeneratedExpression},
		}
		for _, expression := range expressions {
			_, err := precedence.RefuseGroupedTuple(expression.text, described.operatorPrecedence, lexing, described.groupedTupleRefusal)
			if err != nil {
				return fmt.Errorf("%w: column %s.%s %s %v", schemaext.ErrInvalidValue, table, field.Name, expression.clause, err)
			}
		}
	}
	return nil
}

// computedClause names the clause of a computed column as its declaration
// writes the kind, MATERIALIZED, ALIAS or STORED, and computed where the
// declaration names none.
func computedClause(kind string) string {
	if kind = strings.ToUpper(strings.TrimSpace(kind)); kind != "" {
		return kind
	}
	return "computed"
}
