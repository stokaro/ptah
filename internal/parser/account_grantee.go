package parser

import (
	"fmt"
	"strings"

	"ptah.run/core/ptaherr"
	"ptah.run/internal/lexer"
)

// accountRoleHost is the host of the account a grantee written without a host
// names, and the only host a grantee written as an account may name.
const accountRoleHost = "%"

// expectGrantee reads the name of a grantee of GRANT or REVOKE, and of a member
// or a role of a membership grant.
//
// On a target whose grantees are accounts
// ([descriptor.StatementForms.AccountGrantees]) it reads 'user'@'host' too, as
// SHOW GRANTS and mysqldump write it, with each part a name, a backticked name
// or a string. The account on host % is the principal its user names, so it
// reads as the user alone, the name a grantee written without a host gives.
// Measured on MySQL 26.10 and MariaDB 12.3: TO 'u'@'%', the same with
// backticks or double quotes, and TO u@'%' each grant to u@%, TO 'u' @'%'
// does too, and TO 'u'@ '%' answers Error 1064. An account on another host is refused: a
// declaration names a principal by its name alone, and the name u@localhost
// is the account 'u@localhost'@'%'.
func (p *Parser) expectGrantee() (string, error) {
	if !p.target.grammar.Forms.AccountGrantees {
		return p.expectIdentifier()
	}
	start := p.current.Start
	user, err := p.accountUser()
	if err != nil {
		return "", err
	}
	p.skipWhitespace()
	if !p.current.MatchOperatorValue("@") {
		return user, nil
	}
	p.advance()
	host, err := p.accountHost()
	if err != nil {
		return "", err
	}
	if host != accountRoleHost {
		return "", ptaherr.At(start, fmt.Errorf(
			"grantee %s@%s names an account on host %q, which a declaration cannot name: "+
				"a grantee is a role, or an account on host %s written as its user name alone, as TO %s does",
			user, host, host, accountRoleHost, user))
	}
	return user, nil
}

// accountUser reads the user part of an account: a name as the grantee of a
// role is read, or a single-quoted string, which it returns as the backticked
// name it stands for, so the user reads as the same name either way.
func (p *Parser) accountUser() (string, error) {
	if p.current.Type != lexer.TokenString || !strings.HasPrefix(p.current.Value, "'") {
		return p.expectIdentifier()
	}
	user, ok := lexer.StringValue(p.current.Value, p.stringLiteralOptions())
	if !ok || user == "" {
		return "", ptaherr.At(p.current.Start, fmt.Errorf("expected the user name of an account, got %s", p.current.Value))
	}
	p.advance()
	return "`" + strings.ReplaceAll(user, "`", "``") + "`", nil
}

// accountHost reads the host part of an account, as the text it stands for: a
// string, a backticked name or a bare word, with nothing between it and the @
// before it.
func (p *Parser) accountHost() (string, error) {
	token := p.current
	switch token.Type {
	case lexer.TokenString:
		host, ok := lexer.StringValue(token.Value, p.stringLiteralOptions())
		if !ok {
			return "", ptaherr.At(token.Start, fmt.Errorf("expected the host of the account, got %s", token.Value))
		}
		p.advance()
		return host, nil
	case lexer.TokenIdentifier:
		p.advance()
		if unquoted, quoted := strings.CutPrefix(token.Value, "`"); quoted {
			return strings.ReplaceAll(strings.TrimSuffix(unquoted, "`"), "``", "`"), nil
		}
		return token.Value, nil
	default:
		return "", ptaherr.At(token.Start, fmt.Errorf("expected the host of the account right after @, got %s", token.Type))
	}
}
