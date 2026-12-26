package indexkey

import (
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/pgcollation"
)

// SameKeys reports, for two indexes of dialect, whether each key of the
// reported one has the operator class, the NULLS ordering, the collation and
// the sharding the declared one states for it. What a key indexes and its direction are the shared
// comparison's to compare, and so is a different number of keys, for which it
// answers true.
func SameKeys(declared schemamodel.Index, reported catalog.Index, dialect string) bool {
	declaredParts, reportedParts := declaredParts(declared), reportedParts(reported)
	if len(declaredParts) != len(reportedParts) {
		return true
	}
	for position, part := range declaredParts {
		held := reportedParts[position]
		operator := part.Operator
		if strings.TrimSpace(operator) == "" {
			operator = declared.Operator
		}
		if !SameOperatorClass(operator, held.Operator, dialect) ||
			nullsFirst(part.NullsOrder, part.Desc) != nullsFirst(held.NullsOrder, held.Desc) ||
			!sameCollation(part.Collation, held, declared.Unstated) ||
			!sameSharding(part, held, position, declared.Unstated) {
			return false
		}
	}
	return true
}

// declaredParts are the keys of a declared index, which has columns alone
// where no key states a clause.
func declaredParts(index schemamodel.Index) []schemamodel.IndexPart {
	if len(index.Parts) > 0 {
		return index.Parts
	}
	parts := make([]schemamodel.IndexPart, len(index.Fields))
	for position, field := range index.Fields {
		parts[position] = schemamodel.IndexPart{Name: field}
	}
	return parts
}

// reportedParts are the keys of an index a server reports. A reader that
// reported columns alone reported no clause for any of them.
func reportedParts(index catalog.Index) []catalog.IndexPart {
	if len(index.Parts) > 0 {
		return index.Parts
	}
	parts := make([]catalog.IndexPart, len(index.Columns))
	for position, column := range index.Columns {
		parts[position] = catalog.IndexPart{Name: column}
	}
	return parts
}

// SameOperatorClass reports whether two spellings of an operator class on
// dialect name one class. Letter case, quotes a name does not need and the spacing of the
// parameters do not matter. A class named without its schema matches the class
// of that name in any schema: a declaration that leaves the schema out takes
// the class the search path finds, and a read leaves it out for the same class.
//
// A class spelled on one side alone is a difference, the default class of the
// key's type included: the catalog reports only a class that is not the
// default, and what the default is depends on the type and the server. Neither
// binary's `schema inspect` emits a default class, so no round trip reaches
// this. Recorded in docs/conformance.md.
func SameOperatorClass(declared, reported, dialect string) bool {
	declaredSchema, declaredClass := splitClass(declared, dialect)
	reportedSchema, reportedClass := splitClass(reported, dialect)
	if declaredClass != reportedClass {
		return false
	}
	return declaredSchema == "" || reportedSchema == "" || declaredSchema == reportedSchema
}

// splitClass reads an operator class as a schema, empty where none is named,
// and the class with its parameters. A text that does not read as one is a
// class of that text.
func splitClass(class, dialect string) (schema, name string) {
	class = strings.TrimSpace(class)
	if class == "" {
		return "", ""
	}
	keys, _, ok := Read("k "+class, dialect)
	if !ok || len(keys) != 1 || keys[0].Operator == "" {
		return "", strings.ToLower(class)
	}
	class = strings.ToLower(keys[0].Operator)
	tokens := significantTokens(class, dialect)
	if len(tokens) > 2 && tokens[1].MatchOperatorValue(".") {
		return class[:tokens[0].End], class[tokens[2].Start:]
	}
	return "", class
}

// nullsFirst resolves a key's NULLS ordering to the one the server applies:
// whether NULLs come first.
//
// The default depends on the direction -- NULLS LAST for ASC, NULLS FIRST for
// DESC -- so an omitted ordering and an explicit spelling of that direction's
// default are one key. The reader records only an ordering against the default,
// so resolving both sides is what keeps `ASC` and `ASC NULLS LAST` from
// planning a rebuild against each other while `ASC` and `ASC NULLS FIRST` still
// report one.
func nullsFirst(order string, desc bool) bool {
	switch strings.ToUpper(strings.TrimSpace(order)) {
	case catalog.NullsOrderFirst:
		return true
	case catalog.NullsOrderLast:
		return false
	default:
		return desc
	}
}

// databaseDefault is the name of the collation that stands for the default of
// the database, which a reader reports as none.
const databaseDefault = "default"

// sameCollation reports whether a key orders by the collation declared for it.
// A key that declares none takes the collation of its column or expression,
// which the reader marks as implied. unstated may report a source that has no
// place for the clause, so its silence says nothing about the key.
func sameCollation(declared string, reported catalog.IndexPart, unstated schemamodel.IndexUnstated) bool {
	if declared == "" {
		return unstated.Collations || reported.Collation == "" || reported.CollationImplied
	}
	want, err := pgcollation.Read(declared)
	if err != nil {
		return declared == reported.Collation
	}
	if reported.Collation == "" {
		return pgcollation.Same(want, pgcollation.Name{Name: databaseDefault})
	}
	held, err := pgcollation.Read(reported.Collation)
	if err != nil {
		return declared == reported.Collation
	}
	return pgcollation.Same(want, held)
}

// sameSharding reports whether a key at position is split the way declared for
// it. A key that states none takes what the server gives it, which the reader
// marks as implied, unless its source has no place for the clause. Where no
// reader said how the key is split, as between two schema files, the server's
// rule stands for the answer: it hashes the first key and orders the others.
// A key with a NULLS ordering is ordered, since a hash key has none and the
// renderer writes ASC for it. No other engine than YugabyteDB states a sharding
// on either side.
func sameSharding(declared schemamodel.IndexPart, reported catalog.IndexPart, position int, unstated schemamodel.IndexUnstated) bool {
	if declared.Sharding == "" && reported.Sharding == "" {
		return true
	}
	want := declared.Sharding
	if want == "" && (declared.Desc || declared.NullsOrder != "") {
		want = schemamodel.IndexShardingRange
	}
	if want == "" && (unstated.Sharding || reported.ShardingImplied) {
		return true
	}
	held := reported.Sharding
	if held == "" && reported.Desc {
		held = catalog.IndexShardingRange
	}
	return impliedSharding(want, position) == impliedSharding(held, position)
}

// impliedSharding is stated, or what a server gives a key at position where
// nothing is stated.
func impliedSharding(stated string, position int) string {
	switch {
	case stated != "":
		return stated
	case position == 0:
		return schemamodel.IndexShardingHash
	default:
		return schemamodel.IndexShardingRange
	}
}
