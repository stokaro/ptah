package postgres

import (
	"fmt"
	"strings"

	"ptah.run/catalog"
)

// restatedCheck are the statements that add check to table again as the server
// held it, with its comment. The server's own text states NO INHERIT, NOT VALID
// and NOT ENFORCED; a description without it states the last two alone.
func restatedCheck(table string, check catalog.Constraint) []string {
	definition := check.Definition
	if !strings.HasPrefix(definition, "CHECK ") {
		definition = "CHECK (" + *check.CheckClause + ")"
		if check.NotEnforced {
			definition += " NOT ENFORCED"
		} else if check.NotValid {
			definition += " NOT VALID"
		}
	}
	name, host := quotePostgresIdentifier(check.Name), quotePostgresIdentifierPath(table)
	statements := []string{fmt.Sprintf("ALTER TABLE %s ADD CONSTRAINT %s %s", host, name, definition)}
	if check.Comment != "" {
		statements = append(statements, fmt.Sprintf("COMMENT ON CONSTRAINT %s ON %s IS %s", name, host, quotePostgresLiteral(check.Comment)))
	}
	return statements
}
