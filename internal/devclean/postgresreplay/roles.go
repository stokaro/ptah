package postgresreplay

import (
	"strings"

	"ptah.run/internal/devclean/replay"
	"ptah.run/internal/lexer"
)

// RoleStatements returns the indexes of the SET ROLE and RESET ROLE pairs that
// a plan of Ptah writes. A role that is a member of an owner without its rights
// gives an object to the owner and then runs a few more statements on it as the
// owner:
//
//	ALTER VIEW "v" OWNER TO "payroll";
//	SET ROLE "payroll";
//	GRANT SELECT ON TABLE "v" TO "deployer";
//	RESET ROLE;
//
// A pair counts where an ALTER ... OWNER TO of the same file names the role,
// and where no other role change stands between the two. The ALTER can follow
// the pair: a plan that takes a rule off a view, drops the view and creates it
// again needs the owner's rights before the drop.
//
// The safety of the replay does not come from where the ALTER stands. It comes
// from leaving out both statements of the pair ([guard.Rewrite]), so the replay
// never changes its role, and from [guard.Validate], which reads every
// statement between them by itself and refuses there what it refuses anywhere.
// A SET ROLE without its RESET, of a role the file gives nothing to, inside
// another one, or in any other form is not in the answer, and Validate refuses
// it.
func (g guard) RoleStatements(statements []string) []int {
	owners := make(map[string]bool)
	for _, statement := range statements {
		if owner, ok := newOwner(statement); ok {
			owners[owner] = true
		}
	}
	var pairs []int
	open := -1
	for at, statement := range statements {
		change, role := roleChangeOf(statement)
		switch {
		case change == noRoleChange:
		case change == roleSet && open < 0 && owners[role]:
			open = at
		case change == roleReset && open >= 0:
			pairs, open = append(pairs, open, at), -1
		default:
			// What this one leaves behind decides how the server runs the
			// rest, so no later pair counts either.
			return pairs
		}
	}
	return pairs
}

// Rewrite returns a statement that does nothing for a SET ROLE and a RESET ROLE
// that [guard.RoleStatements] reads as one of a pair, and stmt itself for any
// other. A replay runs as one role from start to end.
func (g guard) Rewrite(stmt string, _ replay.Scope) string {
	if change, _ := pairedRoleChange(stmt); change != noRoleChange {
		return "SELECT 1"
	}
	return stmt
}

// roleChange is what a statement does to the role of its session.
type roleChange uint8

const (
	noRoleChange roleChange = iota
	// roleSet is SET ROLE and one name, and nothing else.
	roleSet
	// roleReset is RESET ROLE, and nothing else.
	roleReset
	// otherRoleChange is every other statement that changes the role or the
	// session's authorization, or may do so.
	otherRoleChange
)

// roleChangeOf reads stmt as a change of role, with the name the server stores
// for the role of a SET ROLE.
func roleChangeOf(stmt string) (roleChange, string) {
	if change, role := pairedRoleChange(stmt); change != noRoleChange {
		return change, role
	}
	tokens := replay.Tokens(stmt, lexerOptions())
	switch replay.NormalizedIdentifier(replay.TokenAt(tokens, 0)) {
	case "SET", "RESET":
	default:
		return noRoleChange, ""
	}
	for _, token := range tokens[1:] {
		switch replay.NormalizedIdentifier(token) {
		case "ROLE", "AUTHORIZATION", "SESSION_AUTHORIZATION", "ALL":
			return otherRoleChange, ""
		}
	}
	return noRoleChange, ""
}

// pairedRoleChange reads stmt as SET ROLE with one name or as RESET ROLE, the
// two forms a plan writes. The whole statement has to be that: a comment
// anywhere in it, a separator before its end or a further token makes it
// something else, so no text can stand between what this reads and what the
// server would.
func pairedRoleChange(stmt string) (roleChange, string) {
	const longest = 3
	scanner := lexer.NewLexerWithOptions(stmt, lexerOptions())
	tokens := make([]lexer.Token, 0, longest)
	ended := false
	for {
		token := scanner.NextToken()
		switch token.Type {
		case lexer.TokenWhitespace:
			continue
		case lexer.TokenEOF:
			return readPairedRoleChange(tokens)
		}
		if ended {
			return noRoleChange, ""
		}
		if token.Type == lexer.TokenSemicolon {
			ended = true
			continue
		}
		if token.Type == lexer.TokenComment || len(tokens) == longest {
			return noRoleChange, ""
		}
		tokens = append(tokens, token)
	}
}

func readPairedRoleChange(tokens []lexer.Token) (roleChange, string) {
	switch {
	case len(tokens) == 2 && replay.Keyword(tokens, 0) == "RESET" && replay.Keyword(tokens, 1) == "ROLE":
		return roleReset, ""
	case len(tokens) == 3 && replay.Keyword(tokens, 0) == "SET" && replay.Keyword(tokens, 1) == "ROLE":
		if role, ok := roleNamed(tokens[2]); ok {
			return roleSet, role
		}
	}
	return noRoleChange, ""
}

// roleNamed is the name the server stores for the role that token writes: an
// unquoted word, folded, or a closed quoted name with its doubled quotes
// undone. A string is not one, and neither is NONE, which the server reads as
// "no role" quoted or not.
func roleNamed(token lexer.Token) (string, bool) {
	name := ""
	switch {
	case quotedIdentifier(token):
		inner, closed := strings.CutSuffix(token.Value[1:], `"`)
		if !closed || strings.Contains(strings.ReplaceAll(inner, `""`, ""), `"`) {
			return "", false
		}
		name = strings.ReplaceAll(inner, `""`, `"`)
	case replay.Keyword([]lexer.Token{token}, 0) != "":
		name = storedName(token)
	}
	return name, name != "" && name != "none"
}

// newOwner is the role that stmt, one ALTER statement, ends with giving an
// object to.
func newOwner(stmt string) (string, bool) {
	tokens := replay.Tokens(stmt, lexerOptions())
	last := len(tokens) - 1
	if last < 3 || replay.Keyword(tokens, 0) != "ALTER" || replay.Keyword(tokens, last-2) != "OWNER" || replay.Keyword(tokens, last-1) != "TO" {
		return "", false
	}
	return roleNamed(tokens[last])
}
