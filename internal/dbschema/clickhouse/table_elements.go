package clickhouse

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/chcolumn"
	"ptah.run/internal/chengine"
	"ptah.run/internal/lexer"
)

// tableElements is what a table's CREATE TABLE lists that no other system
// table reports in a form a statement can take back: its projections, its
// constraints, and the storage clauses of each column. ClickHouse has no
// system table of constraints.
//
// system.projections has no definition the server accepts for every
// projection: measured on 26.10, its query column reads `name` for
// `PROJECTION p INDEX name TYPE basic`, and 24.10 has no settings column at all.
// system.tables.create_table_query prints each element the way ADD PROJECTION
// and MODIFY COLUMN take it back, on both lines, so the elements are read from
// there.
type tableElements struct {
	projections []catalog.Projection
	// checks are the CHECK constraints, and assumptions the ASSUME ones.
	checks      []catalog.Constraint
	assumptions []catalog.Assumption
	// clauses holds the storage clauses of each column that has one, by name.
	clauses map[string][]string
	// indexes names the skipping indexes the statement lists.
	indexes []string
}

// storageClauseKeywords open the clauses of a column definition that say how
// the column is stored. The server prints them after the type, the default and
// the comment, in this order, and in upper case.
var storageClauseKeywords = []string{"CODEC", "STATISTICS", "TTL", "SETTINGS"}

var errTableElements = errors.New("cannot read the elements of the CREATE TABLE the server reports")

// parseTableElements reads the element list of a CREATE TABLE as
// system.tables.create_table_query prints it.
//
// The server prints a column's name in backquotes, always, and a projection
// and a constraint as the bare keywords PROJECTION and CONSTRAINT, so the first
// token of an element tells them apart. A skipping index is read from its own
// system table, and only its name is taken here. A constraint is CONSTRAINT, its name, bare
// unless it needs quoting, CHECK or ASSUME, and the expression as the server
// formats it: measured on 24.10 and 26.10, `v>0 AND v<>5` reads back as
// `(v > 0) AND (v != 5)`. A storage clause starts at its keyword where the
// keyword stands outside parentheses, and runs to the next one or to the end of
// the element. CODEC, STATISTICS and SETTINGS are each followed by a
// parenthesis; TTL is followed by an expression, so a column a DEFAULT names
// TTL, unquoted, would read as a clause, and a rebuild would refuse the column
// rather than lose one.
func parseTableElements(createQuery string) (tableElements, error) {
	tokens := chengine.Tokens(createQuery)
	start := slices.IndexFunc(tokens, func(token lexer.Token) bool { return token.MatchOperatorValue("(") })
	if start < 0 {
		return tableElements{}, fmt.Errorf("%w: it has no element list", errTableElements)
	}
	elements, err := splitElements(tokens[start+1:])
	if err != nil {
		return tableElements{}, err
	}
	out := tableElements{clauses: make(map[string][]string)}
	for _, element := range elements {
		first := element[0]
		switch {
		case first.Type == lexer.TokenIdentifier && first.Value == "PROJECTION":
			projection, err := readProjection(createQuery, element)
			if err != nil {
				return tableElements{}, err
			}
			out.projections = append(out.projections, projection)
		case first.Type == lexer.TokenIdentifier && first.Value == "CONSTRAINT":
			if err := out.readConstraint(createQuery, element); err != nil {
				return tableElements{}, err
			}
		case first.Type == lexer.TokenIdentifier && first.Value == "INDEX" && len(element) > 1:
			if name, ok := chcolumn.UnquoteIdentifier(element[1].Value); ok {
				out.indexes = append(out.indexes, name)
			}
		case first.Type == lexer.TokenIdentifier && len(first.Value) > 0 && first.Value[0] == '`':
			name, ok := chcolumn.UnquoteIdentifier(first.Value)
			if !ok {
				return tableElements{}, fmt.Errorf("%w: column name %s", errTableElements, first.Value)
			}
			if clauses := storageClauses(createQuery, element[1:]); len(clauses) > 0 {
				out.clauses[name] = clauses
			}
		}
	}
	return out, nil
}

// splitElements splits the tokens after the opening parenthesis of the element
// list at the commas that separate elements, up to the parenthesis that closes
// the list. A comma inside an array is the element's: the server prints
// `CONSTRAINT c CHECK arr != [1, 2]` and `DEFAULT [1, 2]`, and split there, the
// check reads as `arr != [1` and the clauses after the default are lost.
func splitElements(tokens []lexer.Token) ([][]lexer.Token, error) {
	var elements [][]lexer.Token
	depth, from := 0, 0
	for i, token := range tokens {
		switch {
		case token.MatchOperatorValue("("), token.MatchOperatorValue("["):
			depth++
		case (token.MatchOperatorValue(")") || token.MatchOperatorValue("]")) && depth > 0:
			depth--
		case token.MatchOperatorValue(")"), token.MatchOperatorValue(",") && depth == 0:
			if i == from {
				return nil, fmt.Errorf("%w: an element is empty", errTableElements)
			}
			elements = append(elements, tokens[from:i])
			if token.MatchOperatorValue(")") {
				return elements, nil
			}
			from = i + 1
		}
	}
	return nil, fmt.Errorf("%w: the element list does not close", errTableElements)
}

// readConstraint reads CONSTRAINT <name> CHECK|ASSUME <expression>, keeping
// the expression as the server spells it.
func (e *tableElements) readConstraint(createQuery string, element []lexer.Token) error {
	if len(element) < 4 || element[1].Type != lexer.TokenIdentifier || element[2].Type != lexer.TokenIdentifier {
		return fmt.Errorf("%w: a constraint has no name, kind and expression", errTableElements)
	}
	name, ok := chcolumn.UnquoteIdentifier(element[1].Value)
	if !ok {
		return fmt.Errorf("%w: constraint name %s", errTableElements, element[1].Value)
	}
	expression := createQuery[element[3].Start:element[len(element)-1].End]
	switch element[2].Value {
	case "CHECK":
		e.checks = append(e.checks, catalog.Constraint{Name: name, Type: "CHECK", CheckClause: new(expression)})
	case "ASSUME":
		e.assumptions = append(e.assumptions, catalog.Assumption{Name: name, Expression: expression})
	default:
		return fmt.Errorf("%w: constraint %s is %s, neither CHECK nor ASSUME", errTableElements, name, element[2].Value)
	}
	return nil
}

// readProjection reads PROJECTION <name> <definition>, keeping the definition
// as the server spells it.
func readProjection(createQuery string, element []lexer.Token) (catalog.Projection, error) {
	if len(element) < 3 || element[1].Type != lexer.TokenIdentifier {
		return catalog.Projection{}, fmt.Errorf("%w: a projection has no name and definition", errTableElements)
	}
	name, ok := chcolumn.UnquoteIdentifier(element[1].Value)
	if !ok {
		return catalog.Projection{}, fmt.Errorf("%w: projection name %s", errTableElements, element[1].Value)
	}
	return catalog.Projection{Name: name, Definition: createQuery[element[2].Start:element[len(element)-1].End]}, nil
}

// storageClauses returns the storage clauses of one column, from the tokens
// after its name, each as the server spells it.
func storageClauses(createQuery string, tokens []lexer.Token) []string {
	var clauses []string
	depth, start := 0, -1
	for i, token := range tokens {
		switch {
		case token.MatchOperatorValue("("):
			depth++
			continue
		case token.MatchOperatorValue(")"):
			depth--
			continue
		}
		if depth != 0 || token.Type != lexer.TokenIdentifier || !slices.Contains(storageClauseKeywords, token.Value) {
			continue
		}
		if token.Value != "TTL" && (i+1 >= len(tokens) || !tokens[i+1].MatchOperatorValue("(")) {
			continue
		}
		if start >= 0 {
			clauses = append(clauses, createQuery[tokens[start].Start:tokens[i-1].End])
		}
		start = i
	}
	if start >= 0 {
		clauses = append(clauses, createQuery[tokens[start].Start:tokens[len(tokens)-1].End])
	}
	return clauses
}

// implicitIndexPrefix begins the name the server gives a minmax index it adds by
// itself for one of the add_minmax_index_for_* settings, such as
// auto_minmax_index_id for the column id. A table with such a setting refuses a
// declared index of that name (code 36).
const implicitIndexPrefix = "auto_minmax_index_"

// withoutImplicitIndexes returns indexes without the ones the server added by
// itself. stated holds, for each table, the indexes its CREATE TABLE lists.
//
// Measured on 25.8 and 26.12, system.data_skipping_indices lists an added index
// beside the declared ones and the table's statement does not. Its creation
// column marks one on 26.12 and does not exist on 25.8. Neither side can state
// such an index: a declaration of it is refused, and DROP INDEX of it leaves a
// table that adds it again.
func withoutImplicitIndexes(indexes []catalog.Index, stated map[string][]string) []catalog.Index {
	return slices.DeleteFunc(indexes, func(index catalog.Index) bool {
		names, read := stated[index.TableName]
		return read && strings.HasPrefix(index.Name, implicitIndexPrefix) && !slices.Contains(names, index.Name)
	})
}

// withTableElements gives the table the projections, the ASSUME constraints
// and the column storage clauses its CREATE TABLE lists, and returns its CHECK
// constraints, which the schema lists beside every other table's, and the names
// of the skipping indexes the statement lists. A column's
// CODEC and TTL become its [chschema.ObservedColumn]; STATISTICS and SETTINGS
// stay in [catalog.Column.StorageClauses], which no comparison reads.
func withTableElements(table *catalog.Table, createQuery string) (checks []catalog.Constraint, indexes []string, err error) {
	elements, err := parseTableElements(createQuery)
	if err != nil {
		return nil, nil, err
	}
	table.Projections = elements.projections
	table.Assumptions = elements.assumptions
	for i := range table.Columns {
		column := &table.Columns[i]
		var storage chschema.ColumnStorage
		for _, clause := range elements.clauses[column.Name] {
			switch {
			case strings.HasPrefix(clause, "CODEC("):
				storage.Codec = strings.TrimSpace(strings.TrimSuffix(strings.TrimPrefix(clause, "CODEC("), ")"))
			case strings.HasPrefix(clause, "TTL "):
				storage.TTL = strings.TrimSpace(strings.TrimPrefix(clause, "TTL "))
			default:
				column.StorageClauses = append(column.StorageClauses, clause)
			}
		}
		if column.Facets, err = chschema.WithObservedColumn(column.Facets, storage); err != nil {
			return nil, nil, err
		}
	}
	for i := range elements.checks {
		elements.checks[i].TableName = table.Name
	}
	return elements.checks, elements.indexes, nil
}
