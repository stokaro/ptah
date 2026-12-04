package chprepare

import (
	"fmt"

	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/chcolumn"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/precedence"
)

// groupedTuples refuses a desired column expression that writes a tuple in a
// group of its own, as ((1, 2)), for the reason the target's descriptor states
// in descriptor.ColumnGrammar.GroupedTupleRefusal. The parser refuses such a
// default in a SQL file, but a default an HCL, YAML or Go source declares
// reaches planning without meeting the parser, and ClickHouse 24.10 stores it
// as a different value than 26.3 and 26.11 do. Every plan prepares its tables
// here, whatever the source, so the refusal reaches all of them.
type groupedTuples struct {
	reason, scheme string
	lexing         lexer.Options
}

// groupedTuplesOf reads the refusal, the operator words that tell a call from
// a group and the lexer options from target's descriptor.
func groupedTuplesOf(target string) groupedTuples {
	described, _ := platform.Lookup(target)
	return groupedTuples{
		reason: described.Grammar.Columns.GroupedTupleRefusal,
		scheme: described.Comparison.OperatorPrecedence,
		lexing: dialectlexer.Options(target),
	}
}

// refuse answers the refusal of the first of fields, the columns of table,
// whose DEFAULT, MATERIALIZED, ALIAS or EPHEMERAL expression writes a tuple in
// a group of its own, and nil when none does.
func (g groupedTuples) refuse(table string, fields []schemamodel.Field) error {
	for _, field := range fields {
		expressions := []struct{ keyword, text string }{
			{keyword: "DEFAULT", text: field.DefaultExpr},
			{keyword: chcolumn.ComputedKeyword(field.GeneratedKind), text: field.GeneratedExpression},
		}
		for _, expression := range expressions {
			if _, err := precedence.RefuseGroupedTuple(expression.text, g.scheme, g.lexing, g.reason); err != nil {
				return fmt.Errorf("%w: ClickHouse column %s.%s %s %v", schemaext.ErrInvalidValue, table, field.Name, expression.keyword, err)
			}
		}
	}
	return nil
}
