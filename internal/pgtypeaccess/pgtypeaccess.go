// Package pgtypeaccess writes and reads the block that gives a PostgreSQL type
// back to its owner and to the roles that may use it, after a plan created the
// type again.
//
// Such a statement names a role. A role belongs to the server, and a plan runs
// on more servers than the one it was made from: a dev server that rehearses
// it, or another server a migration file is applied to. A plain GRANT stops
// the plan where the role is missing, and ALTER TYPE ... OWNER TO also where
// the role that runs it may not give an object away. The block asks the server
// first, and raises a WARNING for what it leaves out.
//
// The planner writes the block, and the guard of a dev replay reads it to judge
// the statements inside, since it refuses every other DO block. Both ends are
// here because the guard accepts no text the planner did not write: [Read]
// writes the block it read again and compares.
package pgtypeaccess

import (
	"fmt"
	"regexp"
	"slices"
	"strings"

	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlident"
)

// Action is what a step does for its role.
type Action int

const (
	// RevokeUsage takes USAGE away.
	RevokeUsage Action = iota
	// RevokeOption takes the right to grant USAGE away.
	RevokeOption
	// GrantUsage gives USAGE.
	GrantUsage
	// GrantUsageWithOption gives USAGE with the right to grant it.
	GrantUsageWithOption
	// SetOwner makes the role the owner.
	SetOwner
)

// actions are the statement of each action, around the type and the role, and
// what a role that is missing goes without.
var actions = map[Action]struct{ before, between, after, lost string }{
	RevokeUsage:          {before: "REVOKE USAGE ON TYPE ", between: " FROM ", lost: "keeps no USAGE on type %s"},
	RevokeOption:         {before: "REVOKE GRANT OPTION FOR USAGE ON TYPE ", between: " FROM ", lost: "keeps no grant option on type %s"},
	GrantUsage:           {before: "GRANT USAGE ON TYPE ", between: " TO ", lost: "gets no USAGE on type %s"},
	GrantUsageWithOption: {before: "GRANT USAGE ON TYPE ", between: " TO ", after: " WITH GRANT OPTION", lost: "gets no USAGE on type %s"},
	SetOwner:             {before: "ALTER TYPE ", between: " OWNER TO ", lost: "cannot own type %s"},
}

// Step is one change of the access to a type.
type Step struct {
	Action Action
	// Role is the role, as the server stores its name.
	Role string
}

// Statement is the statement of step on the type path names, a name with its
// schema or without one, in SQL.
func (s Step) Statement(path string) string {
	action := actions[s.Action]
	return action.before + path + action.between + sqlident.Quote("postgres", s.Role) + action.after
}

// Block is the DO block that runs steps on the type path names, in order. The
// path has quotes around each part, as [Read] asks for. Each
// one runs where its role exists. The owner changes where the role that runs the
// block may give the type away: the server asks for SET on the new owner, or
// for membership before PostgreSQL 16, and, except of a superuser, for CREATE of
// the new owner on the schema.
func Block(path string, steps []Step) string {
	body := blockBody(path, steps)
	tag := "$ptah$"
	for n := 1; strings.Contains(body, tag); n++ {
		tag = fmt.Sprintf("$ptah%d$", n)
	}
	return "DO " + tag + body + tag
}

func blockBody(path string, steps []Step) string {
	var body strings.Builder
	body.WriteString("\nBEGIN\n")
	for _, step := range steps {
		role := sqlident.StringLiteral(step.Role)
		fmt.Fprintf(&body, "    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = %s) THEN\n        RAISE WARNING '%%', %s;\n", role,
			sqlident.StringLiteral(fmt.Sprintf("role %q does not exist on this server, so it "+actions[step.Action].lost, step.Role, path)))
		if step.Action == SetOwner {
			fmt.Fprintf(&body, `    ELSIF NOT pg_catalog.pg_has_role(%[1]s, CASE WHEN pg_catalog.current_setting('server_version_num')::integer >= 160000 THEN 'SET' ELSE 'MEMBER' END)
        OR NOT (SELECT rolsuper FROM pg_catalog.pg_roles WHERE rolname = current_user) AND NOT pg_catalog.has_schema_privilege(%[1]s,
            (SELECT typnamespace FROM pg_catalog.pg_type WHERE oid = %[2]s::pg_catalog.regtype), 'CREATE') THEN
        RAISE WARNING '%%', %[3]s;
`, role, sqlident.StringLiteral(path), sqlident.StringLiteral(NotGivenBack("type "+path, step.Role)))
		}
		fmt.Fprintf(&body, "    ELSE\n        %s;\n    END IF;\n", step.Statement(path))
	}
	body.WriteString("END\n")
	return body.String()
}

// NotGivenBack says why object stays with the role that runs a plan instead of
// going back to owner.
func NotGivenBack(object, owner string) string {
	return fmt.Sprintf("%s belongs to role %q, and the role that runs this plan may not give it back: it needs the right to SET ROLE to %q, "+
		"and %q needs CREATE on the schema. The type will belong to the role that runs this plan", object, owner, owner, owner)
}

// step matches one step of a block, with the statement it runs.
var step = regexp.MustCompile(`(?m)^        ((?:GRANT|REVOKE|ALTER TYPE) (?:[^;"]|"(?:[^"]|"")*")+);$`)

// quotedPath is a type name as a plan writes it: each part in quotes, with a
// schema or without one. Any other text in its place could hold a comment or a
// string, where a quote means nothing to the server and a semicolon behind it
// ends the statement.
var quotedPath = regexp.MustCompile(`^"(?:[^"]|"")+"(?:\."(?:[^"]|"")+")?$`)

// Read answers with the statements of a block [Block] wrote, given as the tokens
// of the DO statement, and false for any other statement.
func Read(tokens []lexer.Token) ([]string, bool) {
	if len(tokens) != 2 || !tokens[0].MatchIdentifierValue("DO") || tokens[1].Type != lexer.TokenString {
		return nil, false
	}
	text := tokens[1].Value
	open := strings.Index(strings.TrimPrefix(text, "$"), "$") + 2
	if !strings.HasPrefix(text, "$") || open < 2 || len(text) < 2*open {
		return nil, false
	}
	body := text[open : len(text)-open]
	var path string
	var steps []Step
	var statements []string
	for _, match := range step.FindAllStringSubmatch(body, -1) {
		on, read, ok := readStatement(match[1])
		if !ok {
			return nil, false
		}
		path, steps, statements = on, append(steps, read), append(statements, match[1])
	}
	if len(steps) == 0 || blockBody(path, steps) != body {
		return nil, false
	}
	return statements, true
}

// readStatement reads a statement [Step.Statement] wrote.
func readStatement(statement string) (path string, read Step, ok bool) {
	for _, action := range slices.Backward([]Action{RevokeUsage, RevokeOption, GrantUsage, GrantUsageWithOption, SetOwner}) {
		parts := actions[action]
		rest, starts := strings.CutPrefix(statement, parts.before)
		rest, ends := strings.CutSuffix(rest, parts.after)
		at := strings.LastIndex(rest, parts.between+`"`)
		if !starts || !ends || at < 0 {
			continue
		}
		role := rest[at+len(parts.between):]
		read = Step{Action: action, Role: sqlident.UnquoteDoubleQuoted(role)}
		if path = rest[:at]; quotedPath.MatchString(path) && read.Statement(path) == statement {
			return path, read, true
		}
	}
	return "", Step{}, false
}
