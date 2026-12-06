package atlasschema

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/internal/chpolicyexport"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlreach"
)

// refuseDropsOfOutlivedPolicies refuses a rehearsed plan that drops a
// ClickHouse row policy current, the target's read, holds for a table it does
// not hold: a policy the server kept when the table was dropped.
//
// The baseline the rehearsal writes onto the dev database is what a schema
// can declare, which leaves such a policy out ([chpolicyexport.Without]). The
// policy outlives the dev database too, so the reset that ends the run could
// not drop it either. The dev database therefore never holds it, and the
// statement fails there with code 523, whether or not the replay guard trusts
// the SQL. Trust is not a remedy, and the refusal names the one that works:
// drop the policy on the target outside the plan, after which a new plan
// holds no such statement.
//
// A statement is matched to a policy by the statement that drops the policy,
// rendered as the plan renders it, and compared token by token without
// whitespace, comments or a trailing semicolon. statements are the plan's, as
// the target runs them, and dialect is the target's.
//
// The two texts cannot drift apart. The plan's step and [chpolicyexport]
// build the operation with the one constructor, [chast.NewRowPolicy], and
// render it through the one ClickHouse handler, whose DROP ROW POLICY reads
// only the policy's name, database and table: the rendering context decides
// whether the drop renders at all, never its text. A change to the handler
// changes both texts alike, and
// TestRefuseDropsOfOutlivedPolicies_MatchesThePlansDrop renders both and
// fails when they part.
func refuseDropsOfOutlivedPolicies(statements []string, current *catalog.Database, dialect string) error {
	outlived, err := chpolicyexport.Outlived(current)
	if err != nil || len(outlived) == 0 {
		return err
	}
	escapes := sqlreach.DialectUsesBackslashEscapes(dialect)
	for i, statement := range statements {
		tokens := executedTokens(statement, escapes, dialect)
		for _, policy := range outlived {
			if !slices.EqualFunc(tokens, executedTokens(policy.Drop, escapes, dialect), sameToken) {
				continue
			}
			drop := strings.TrimSuffix(strings.TrimSpace(policy.Drop), ";")
			return fmt.Errorf("statement %d cannot be rehearsed on the dev database: it drops %s, which the target holds "+
				"for a table it does not hold; no dev database holds such a policy, so the statement fails there "+
				"whether or not the SQL is trusted; drop the policy on the target outside the plan, with %s, and plan again",
				i+1, policy, drop)
		}
	}
	return nil
}

// executedTokens are the tokens of statement the server executes: without
// whitespace and comments, and without the semicolons that end it.
func executedTokens(statement string, escapes bool, dialect string) []lexer.Token {
	tokens := sqlreach.SignificantTokens(statement, escapes, dialect)
	for len(tokens) > 0 && tokens[len(tokens)-1].Value == ";" {
		tokens = tokens[:len(tokens)-1]
	}
	return tokens
}

func sameToken(a, b lexer.Token) bool {
	return a.Type == b.Type && a.Value == b.Value
}
