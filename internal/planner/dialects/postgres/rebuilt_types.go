package postgres

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/difftypes"
	"ptah.run/core/schemaext"
	"ptah.run/feature/pgtype"
	"ptah.run/internal/enumrebuild"
)

// refuseUsedTypeRebuilds refuses a change that drops a domain, a composite type
// or a range type and creates it again while a column has the type. ALTER has no
// form for these changes, and the server drops no type a column has.
func refuseUsedTypeRebuilds(diff *difftypes.SchemaDiff) error {
	for _, change := range diff.FeatureChanges {
		var columns []string
		for _, use := range diff.RebuiltTypeColumns {
			if use.Type.Key() == change.Subject.Key() {
				columns = append(columns, use.Table+"."+use.Column)
			}
		}
		if len(columns) == 0 {
			continue
		}
		var clauses []string
		switch value := change.Value.(type) {
		case *pgtype.DomainChange:
			clauses = value.Differs
		case *pgtype.CompositeChange:
			clauses = value.Differs
		case *pgtype.RangeChange:
			clauses = value.Differs
		}
		clauses = slices.DeleteFunc(slices.Clone(clauses), func(clause string) bool { return rebuiltClauses[clause] == "" })
		for i, clause := range clauses {
			clauses[i] = rebuiltClauses[clause]
		}
		label, name := pgtype.Label(change.Subject), pgtype.TargetOf(change.Subject).QualifiedName()
		return &enumrebuild.RefusedError{Type: change.Subject, Reason: fmt.Sprintf(
			"%s %s changes %s, for which PostgreSQL has no ALTER, so the plan drops the type and creates it again, and the server drops no type a column has: %s; "+
				"give each column another type in a migration of its own first, or leave the type as it is with --exclude '%s[type=%s]'",
			label, name, strings.Join(clauses, " and "), strings.Join(columns, ", "), name, excludedAs[schemaext.Kind(change.Subject.Kind)])}
	}
	return nil
}

// excludedAs is the word --exclude selects each kind of type by.
var excludedAs = map[schemaext.Kind]string{pgtype.DomainKind: "domain", pgtype.CompositeKind: "composite", pgtype.RangeKind: "range"}

// rebuiltClauses names, in a message, each difference that creates a type
// again.
var rebuiltClauses = map[string]string{
	pgtype.DiffBaseType: "its base type", pgtype.DiffCollate: "its COLLATE clause", pgtype.DiffAttributes: "its attributes",
	pgtype.DiffSubtype: "its SUBTYPE", pgtype.RangeSubtypeOpClass: "its SUBTYPE_OPCLASS", pgtype.RangeCollation: "its COLLATION",
	pgtype.RangeCanonical: "its CANONICAL function", pgtype.RangeSubtypeDiff: "its SUBTYPE_DIFF function",
	pgtype.RangeMultirangeTypeName: "its MULTIRANGE_TYPE_NAME",
}
