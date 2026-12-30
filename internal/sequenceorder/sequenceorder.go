// Package sequenceorder answers which tables of a declaration a table is
// created after because a column default of it draws, with nextval, from a
// sequence another table's serial or identity column creates.
//
// It serves both orderings of a declaration: the dependency graph
// core/schemamodel builds when it finalizes a declaration, which the renderer
// reads, and the one internal/deporder builds for a plan. Each describes its
// columns with [Column], so the rule is written once and the stable model
// package exports nothing for it.
package sequenceorder

import (
	"slices"
	"strings"

	"ptah.run/internal/pgname"
	"ptah.run/internal/tableref"
)

// Column is one column of a declaration, as [Dependencies] reads it.
type Column struct {
	// Table is the qualified name of the column's table, as the
	// declaration's tables spell it. It is the key and the value of the
	// result.
	Table string
	// Schema is the schema of the column's table as declared, blank for the
	// default schema, and TableName the table's name.
	Schema, TableName string
	// Name and Type describe the column. Its identity options may specify
	// the name another column's Default references.
	Name, Type, IdentityGeneration, IdentityOptions, Default string
}

// creator is a table that creates a sequence with one of its columns, and
// that sequence's name.
type creator struct {
	table, schema, sequence string
}

// Dependencies returns, keyed by [Column.Table], the tables a column default
// of that table draws a sequence from: a table whose serial or identity column
// creates a sequence that the default, nothing but a nextval call, names. A
// table is created after each table it maps to, since the sequence exists once
// its creator's CREATE TABLE has run: PostgreSQL 18.7 refuses t_borrow (id int
// DEFAULT nextval('t_owner_id_seq')) ahead of t_owner (id serial) with
// `relation "t_owner_id_seq" does not exist`.
//
// The sequence takes the explicit name in an identity clause or the name
// PostgreSQL derives from the table and column. A default names it as
// its author wrote it, and a document names the default schema or leaves it
// out as it pleases, on the table and on the default alike, so a name with no
// exact match pairs with the one creator of that name a default-schema
// spelling can mean, as schemamodel.FacetParentTable pairs a parent; where
// several can, the table depends on each. A sequence no table creates, such as
// one declared on its own, a table that draws from its own column's sequence,
// and a default that is any other expression, add nothing. The result is
// empty, not nil, for columns with no such default, and columns is not
// modified.
func Dependencies(columns []Column) map[string][]string {
	dependencies := make(map[string][]string)
	var creators []creator
	for _, column := range columns {
		if sequence, ok := pgname.ColumnSequence(column.TableName, column.Name, column.Type, column.IdentityGeneration, column.IdentityOptions); ok {
			creators = append(creators, creator{table: column.Table, schema: column.Schema, sequence: sequence})
		}
	}
	if len(creators) == 0 {
		return dependencies
	}
	for _, column := range columns {
		spelled, ok := pgname.NextvalSequence(column.Default)
		if !ok {
			continue
		}
		// Fold unquoted regclass components before Parse removes quotes.
		// A quoted "NewCode" and an unquoted NewCode name different sequences.
		ref, parsed := tableref.Parse(strings.Join(pgname.Tokens(spelled), " "))
		if !parsed {
			continue
		}
		for _, drawn := range creatorsOf(creators, ref) {
			if drawn.table != column.Table && !slices.Contains(dependencies[column.Table], drawn.table) {
				dependencies[column.Table] = append(dependencies[column.Table], drawn.table)
			}
		}
	}
	return dependencies
}

// creatorsOf answers the creators a nextval default naming ref draws from; see
// [Dependencies].
func creatorsOf(creators []creator, ref tableref.Ref) []creator {
	var exact, unqualified, sameName []creator
	for _, candidate := range creators {
		if candidate.sequence != ref.Name {
			continue
		}
		switch candidate.schema {
		case ref.Schema:
			exact = append(exact, candidate)
		case "":
			unqualified = append(unqualified, candidate)
		}
		sameName = append(sameName, candidate)
	}
	switch {
	case len(exact) > 0:
		return exact
	case ref.Schema != "":
		return unqualified
	default:
		return sameName
	}
}
