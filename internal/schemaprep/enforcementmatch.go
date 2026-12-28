package schemaprep

import (
	"fmt"
	"strings"

	"ptah.run/core/schemamodel"
)

// EnforcementAndMatch reports clauses a destination cannot express in
// declaration order. A nil writesCheck refuses every NOT ENFORCED check.
func EnforcementAndMatch(database *schemamodel.Database, writesCheck func(schemamodel.Constraint) bool) []string {
	var clauses []string
	for _, field := range database.Fields {
		if field.Check != "" && field.CheckNotEnforced {
			clauses = append(clauses, fmt.Sprintf("the CHECK of column %q is NOT ENFORCED", field.Name))
		}
		if field.Foreign == "" {
			continue
		}
		if field.ForeignKeyNotEnforced {
			clauses = append(clauses, fmt.Sprintf("the foreign key of column %q is NOT ENFORCED", field.Name))
		}
		if field.ForeignKeyMatch != "" {
			clauses = append(clauses, fmt.Sprintf("the foreign key of column %q is MATCH %s",
				field.Name, strings.ToUpper(field.ForeignKeyMatch)))
		}
	}
	for _, constraint := range database.Constraints {
		if constraint.NotEnforced && (!strings.EqualFold(constraint.Type, "CHECK") || writesCheck == nil || !writesCheck(constraint)) {
			clauses = append(clauses, fmt.Sprintf("%s %q is NOT ENFORCED", strings.ToUpper(constraint.Type), constraint.Name))
		}
		if constraint.Match != "" && IsForeignKeyConstraint(constraint) {
			clauses = append(clauses, fmt.Sprintf("FOREIGN KEY %q is MATCH %s",
				constraint.Name, strings.ToUpper(constraint.Match)))
		}
	}
	return clauses
}
