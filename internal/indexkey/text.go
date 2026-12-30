package indexkey

import (
	"slices"
	"strings"

	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/pgcollation"
	"ptah.run/internal/sqlident"
)

// Text writes what part indexes with its collation and its sharding, for a
// document that has a place for the text of a key and none for the two clauses:
// `"name" COLLATE "C"`. [ReadTexts] reads it back. The operator class, the
// direction and the NULLS ordering are left out, since such a document states
// them on their own. stated is false for a part that states neither clause.
func Text(part schemamodel.IndexPart) (text string, stated bool) {
	var clauses []string
	if part.Collation != "" {
		collation := part.Collation
		if name, err := pgcollation.Read(collation); err == nil {
			collation = name.SQL()
		}
		clauses = append(clauses, "COLLATE "+collation)
	}
	switch {
	case part.Sharding == schemamodel.IndexShardingHash:
		clauses = append(clauses, "HASH")
	case part.Sharding == schemamodel.IndexShardingRange && !part.Desc:
		// DESC says the same of the key it stands on.
		clauses = append(clauses, "ASC")
	}
	if len(clauses) == 0 {
		return "", false
	}
	key := "(" + part.Expr + ")"
	if part.Name != "" {
		key = `"` + strings.ReplaceAll(part.Name, `"`, `""`) + `"`
	}
	return key + " " + strings.Join(clauses, " "), true
}

// ReadTexts returns indexes with each key whose expression is the text of a
// whole key read apart, as dialect writes one: `"name" COLLATE "C"` is the
// column under that collation. A source that keeps the text of a key, such as
// an HCL `expr`, does not know its target, so the comparison and the lowering,
// which do, each read the texts first. Any other expression, and every key of a
// dialect whose keys take no such clause, stays as it is. indexes itself is not
// changed.
func ReadTexts(indexes []schemamodel.Index, dialect string) []schemamodel.Index {
	grammar := grammars.Get(dialect)
	if !grammar.KeyClauses && !grammar.KeyCalls {
		return indexes
	}
	var read []schemamodel.Index
	for position, index := range indexes {
		parts, changed := readPartTexts(index.Parts, dialect)
		if !changed {
			continue
		}
		if read == nil {
			read = slices.Clone(indexes)
		}
		read[position].Parts = parts
		read[position].Fields = make([]string, len(parts))
		for at, part := range parts {
			read[position].Fields[at] = part.Name + part.Expr
		}
	}
	if read == nil {
		return indexes
	}
	return read
}

// readPartTexts reads the texts among parts, and reports whether there was one.
func readPartTexts(parts []schemamodel.IndexPart, dialect string) (read []schemamodel.IndexPart, changed bool) {
	for _, part := range parts {
		keys, ok := readPartText(part, dialect)
		if !ok {
			read = append(read, part)
			continue
		}
		changed = true
		for _, key := range keys {
			settled := part
			settled.Name, settled.Expr, settled.Collation = columnName(key.Column), key.Expr, key.Collation
			settled.Sharding, settled.Desc = key.Sharding, part.Desc || key.Desc
			if key.Operator != "" {
				settled.Operator = key.Operator
			}
			if key.NullsOrder != "" {
				settled.NullsOrder = key.NullsOrder
			}
			read = append(read, settled)
		}
	}
	return read, changed
}

// columnName is the name a column written in a key has: folded where it stands
// without quotes.
func columnName(written string) string {
	if strings.HasPrefix(written, `"`) {
		return sqlident.UnquoteDoubleQuoted(written)
	}
	return identifier.FoldLower.Apply(written)
}

// readPartText reads the expression of part as the text of a key. ok is false
// for a part that is a column or has read clauses already, and for a text that
// states no collation and no sharding and is no column in parentheses: its last
// word may be an operand, as in `NOT b`, and no operator class.
func readPartText(part schemamodel.IndexPart, dialect string) (keys []Key, ok bool) {
	if part.Expr == "" || part.Collation != "" || part.Sharding != "" {
		return nil, false
	}
	keys, suffixed, understood := Read(part.Expr, dialect)
	if !understood {
		return nil, false
	}
	key := keys[0]
	// A direction belongs to the key. Left in the expression, DESC makes
	// the declaration differ from the same key read from the database.
	if key.Expr != "" && key.Desc {
		return keys, true
	}
	if !grammars.Get(dialect).KeyClauses {
		return nil, false
	}
	column := key.Column != "" && suffixed && key.Operator == "" && !key.Desc && key.NullsOrder == ""
	return keys, column || key.Collation != "" || key.Sharding == schemamodel.IndexShardingHash ||
		key.Sharding == schemamodel.IndexShardingRange && !key.Desc
}
