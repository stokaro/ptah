package parser

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/lexer"
)

// parseAlterRoleMember reads the database membership syntax SQL Server
// exports. A schema declares the memberships to keep. DROP MEMBER belongs
// to the migration that removes an omitted membership.
func (p *Parser) parseAlterRoleMember() (ast.Node, error) {
	p.advance()
	p.skipWhitespace()
	role, err := p.expectGrantee()
	if err != nil {
		return nil, err
	}
	p.skipWhitespace()
	if err := p.expectWords("ADD", "MEMBER"); err != nil {
		return nil, fmt.Errorf("expected ADD MEMBER after ALTER ROLE: %w", err)
	}
	p.skipWhitespace()
	member, err := p.expectGrantee()
	if err != nil {
		return nil, err
	}
	return ast.NewGrantRoleMembership(role, member), nil
}

func (p *Parser) parseCreateDatabaseUser() (ast.Node, error) {
	p.advance()
	p.skipWhitespace()
	name, err := p.expectGrantee()
	if err != nil {
		return nil, err
	}
	node := ast.NewCreateRole(name)
	node.DatabaseUser = true
	node.Inherit = true
	p.skipWhitespace()
	switch {
	case p.current.MatchIdentifierValue("WITHOUT"):
		if err := p.expectWords("WITHOUT", "LOGIN"); err != nil {
			return nil, err
		}
	case p.current.MatchIdentifierValue("FOR"), p.current.MatchIdentifierValue("FROM"):
		p.advance()
		p.skipWhitespace()
		if err := p.expectWords("LOGIN"); err != nil {
			return nil, err
		}
		p.skipWhitespace()
		node.LoginName, err = p.expectGrantee()
		if err != nil {
			return nil, err
		}
	default:
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("CREATE USER %s requires WITHOUT LOGIN or FOR LOGIN", name))
	}
	return node, nil
}

// grantsRoleMembership reports whether the GRANT whose first word after GRANT
// is the current token grants a role rather than privileges on an object: its
// list reaches TO before any ON. A privilege grant names its object with ON
// before its grantees with TO, and a membership grant names no object, so the
// first of the two words decides. A quoted name is no keyword, so a role
// called "on" or `to` decides nothing, and neither does a word inside
// parentheses, such as a column called to in `GRANT UPDATE (to) ON t`.
//
// The words are read from a copy of the lexer, so the cursor stays where it
// is for whichever parse follows.
func (p *Parser) grantsRoleMembership() bool {
	scan := *p.lexer
	depth := 0
	for token := p.current; ; token = nextSignificantToken(&scan) {
		switch {
		case token.Type == lexer.TokenEOF || token.Type == lexer.TokenSemicolon:
			return false
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")"):
			depth--
		case depth > 0:
		case token.MatchIdentifierValue("ON"):
			return false
		case token.MatchIdentifierValue("TO"):
			return true
		}
	}
}

// parseGrantRoleMembership parses GRANT role[, ...] TO member[, ...] with
// GRANT consumed, and the options that may follow: WITH ADMIN OPTION, which
// every engine with memberships spells, and PostgreSQL 16's WITH ADMIN, INHERIT
// or SET, each followed by OPTION, TRUE or FALSE, in a comma-separated list.
// This is the statement `ptah db read` prints for a membership. It returns one
// [ast.GrantRoleMembershipNode] per role and member, in the order written.
//
// GRANTED BY is refused, as on REVOKE: memberships are not keyed by grantor
// here. A target that holds an option per membership in fewer forms than this
// reads refuses the option when it renders it. So is a role written as a word
// the target reads as a privilege; see [Parser.refusePrivilegeWordRole].
func (p *Parser) parseGrantRoleMembership() (ast.Node, error) {
	roles, err := p.parseRoleNameList("expected the name of the role GRANT grants", p.refusePrivilegeWordRole)
	if err != nil {
		return nil, err
	}
	if err := p.expect(lexer.TokenIdentifier, "TO"); err != nil {
		return nil, fmt.Errorf("expected TO after the roles GRANT grants: %w", err)
	}
	members, err := p.parseRoleNameList("expected the name of the role GRANT makes a member", nil)
	if err != nil {
		return nil, err
	}
	options, err := p.parseMembershipOptions()
	if err != nil {
		return nil, err
	}
	p.skipWhitespace()
	if p.current.MatchIdentifierValue("GRANTED") {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf(
			"GRANT ... GRANTED BY is not supported: memberships are not keyed by grantor here"))
	}
	grants := &ast.StatementList{}
	for _, role := range roles {
		for _, member := range members {
			grants.Statements = append(grants.Statements,
				ast.NewGrantRoleMembership(role, member).SetOptions(options.admin, options.inherit, options.set))
		}
	}
	return grants, nil
}

// parseRoleNameList reads a comma-separated list of role names, and fails with
// what when a name is missing. check, when not nil, is asked about each name
// before it is read, and its error refuses the statement.
func (p *Parser) parseRoleNameList(what string, check func() error) ([]string, error) {
	var names []string
	for {
		p.skipWhitespace()
		if check != nil {
			if err := check(); err != nil {
				return nil, err
			}
		}
		name, err := p.expectGrantee()
		if err != nil {
			return nil, fmt.Errorf("%s: %w", what, err)
		}
		names = append(names, name)
		p.skipWhitespace()
		if !p.current.MatchOperatorValue(",") {
			return names, nil
		}
		p.advance()
	}
}

// refusePrivilegeWordRole refuses the current token as the name of a role a
// GRANT grants when it is an unquoted word the target reads as a privilege:
// ALL, which every engine reads as all privileges and refuses without ON, and
// the words the descriptor lists in
// [descriptor.StatementForms.PrivilegeKeywords], such as MySQL's SELECT.
// Read as a role, `GRANT ALL TO app` plans a membership in a role called all,
// which the server refuses after the plan has already revoked what it
// replaces. A quoted word is a role's name, and PostgreSQL, which lists no
// words, reads `GRANT select TO app` as the role select, as the server does.
func (p *Parser) refusePrivilegeWordRole() error {
	if p.current.Type != lexer.TokenIdentifier {
		return nil
	}
	word := strings.ToUpper(p.current.Value)
	if word != "ALL" && !slices.Contains(p.target.grammar.Forms.PrivilegeKeywords, word) {
		return nil
	}
	return ptaherr.At(p.current.Start, fmt.Errorf(
		"GRANT %s TO ... names no object: %s is a privilege here, which GRANT gives ON an object; "+
			"to grant a role of that name, quote it", p.current.Value, word))
}

// membershipOptions are the options a GRANT of a role states, each nil when
// the statement does not state it.
type membershipOptions struct {
	admin, inherit, set *bool
}

// parseMembershipOptions reads the WITH clause of a GRANT of a role, and no
// options when there is none. An option stated twice is refused, as
// PostgreSQL refuses it.
func (p *Parser) parseMembershipOptions() (membershipOptions, error) {
	var options membershipOptions
	p.skipWhitespace()
	if !p.current.MatchIdentifierValue("WITH") {
		return options, nil
	}
	p.advance()
	for {
		p.skipWhitespace()
		start := p.current.Start
		name, err := p.expectIdentifier()
		if err != nil {
			return membershipOptions{}, fmt.Errorf("expected ADMIN, INHERIT or SET after WITH: %w", err)
		}
		var target **bool
		switch strings.ToUpper(name) {
		case "ADMIN":
			target = &options.admin
		case "INHERIT":
			target = &options.inherit
		case "SET":
			target = &options.set
		default:
			return membershipOptions{}, ptaherr.At(start, fmt.Errorf(
				"unknown role membership option %s: expected ADMIN, INHERIT or SET", name))
		}
		if *target != nil {
			return membershipOptions{}, ptaherr.At(start, fmt.Errorf("role membership option %s is stated twice", strings.ToUpper(name)))
		}
		p.skipWhitespace()
		valueStart := p.current.Start
		value, err := p.expectIdentifier()
		if err != nil {
			return membershipOptions{}, fmt.Errorf("expected OPTION, TRUE or FALSE after %s: %w", strings.ToUpper(name), err)
		}
		switch strings.ToUpper(value) {
		case "OPTION", "TRUE":
			*target = new(true)
		case "FALSE":
			*target = new(false)
		default:
			return membershipOptions{}, ptaherr.At(valueStart, fmt.Errorf(
				"expected OPTION, TRUE or FALSE after %s, got %s", strings.ToUpper(name), value))
		}
		p.skipWhitespace()
		if !p.current.MatchOperatorValue(",") {
			return options, nil
		}
		p.advance()
	}
}
