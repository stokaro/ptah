package parser

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/sqlext"
	"ptah.run/internal/lexer"
	"ptah.run/internal/mysqlgrants"
	"ptah.run/internal/pgroleaccess"
	"ptah.run/internal/rolepassword"
	"ptah.run/internal/viewcolumns"
)

// This file holds the statement grammar for the PostgreSQL schema objects that
// Ptah's own renderer emits: sequences, roles, grants, default privileges,
// policies, ALTER TABLE ... ENABLE ROW LEVEL SECURITY and materialized views. A
// frontend that refuses them leaves `ptah schema render` unable to read back the
// SQL it has just written (issue #932).

// parseCreateSequence parses CREATE SEQUENCE [IF NOT EXISTS] name [options].
func (p *Parser) parseCreateSequence() (*ast.CreateSequenceNode, error) {
	if err := p.expect(lexer.TokenIdentifier, "SEQUENCE"); err != nil {
		return nil, err
	}
	p.skipWhitespace()

	ifNotExists, err := p.parseOptionalIfNotExists()
	if err != nil {
		return nil, err
	}
	p.skipWhitespace()

	start := p.current.Start
	schema, name, err := p.parseSchemaQualifiedName("sequence name")
	if err != nil {
		return nil, err
	}
	if schema, err = p.createdSchemaOnPath(start, schema, name); err != nil {
		return nil, err
	}

	sequence := ast.NewCreateSequence(name).SetSchema(schema)
	if ifNotExists {
		sequence.SetIfNotExists()
	}
	if err := p.parseSequenceOptions(sequence); err != nil {
		return nil, err
	}
	return sequence, nil
}

// parseSequenceOptions consumes the option list that follows a sequence name.
func (p *Parser) parseSequenceOptions(sequence *ast.CreateSequenceNode) error {
	for {
		p.skipWhitespace()
		if p.atStatementEnd() {
			return nil
		}
		if p.current.Type != lexer.TokenIdentifier {
			return ptaherr.At(p.current.Start, fmt.Errorf("unsupported CREATE SEQUENCE option"))
		}
		keyword := strings.ToUpper(p.current.Value)
		p.advance()
		if err := p.applySequenceOption(sequence, keyword); err != nil {
			return err
		}
	}
}

// applySequenceOption applies one CREATE SEQUENCE option keyword.
func (p *Parser) applySequenceOption(sequence *ast.CreateSequenceNode, keyword string) error {
	switch keyword {
	case "AS":
		return p.applySequenceAs(sequence)
	case "INCREMENT", "START", "MINVALUE", "MAXVALUE", "CACHE":
		return p.applySequenceNumericOption(sequence, keyword)
	case "CYCLE":
		sequence.SetCycle(true)
		return nil
	case "NOCACHE", "NOMINVALUE", "NOMAXVALUE", "NOCYCLE", "NOORDER", "NO":
		return p.applySequenceNoOption(sequence, keyword)
	case "OWNED":
		return p.applySequenceOwnedBy(sequence)
	default:
		return ptaherr.At(p.current.Start, fmt.Errorf("unsupported CREATE SEQUENCE option: %s", keyword))
	}
}

func (p *Parser) applySequenceAs(sequence *ast.CreateSequenceNode) error {
	p.skipWhitespace()
	asType, err := p.expectIdentifier()
	if err != nil {
		return fmt.Errorf("expected type after AS in CREATE SEQUENCE: %w", err)
	}
	sequence.SetAs(asType)
	return nil
}

// applySequenceNumericOption handles the options that take a single integer,
// including the optional BY / WITH filler word PostgreSQL allows.
func (p *Parser) applySequenceNumericOption(sequence *ast.CreateSequenceNode, keyword string) error {
	p.skipWhitespace()
	if p.current.MatchIdentifierValue("BY") || p.current.MatchIdentifierValue("WITH") {
		p.advance()
		p.skipWhitespace()
	}
	value, err := p.parseSignedInteger()
	if err != nil {
		return fmt.Errorf("expected integer after %s in CREATE SEQUENCE: %w", keyword, err)
	}
	switch keyword {
	case "INCREMENT":
		sequence.SetIncrement(value)
	case "START":
		sequence.SetStart(value)
	case "MINVALUE":
		sequence.SetMinValue(value)
	case "MAXVALUE":
		sequence.SetMaxValue(value)
	case "CACHE":
		sequence.SetCache(value)
	}
	return nil
}

// applySequenceNoOption checks the spelling before restoring a default.
// An explicit zero cache must survive a round trip through the schema.
func (p *Parser) applySequenceNoOption(sequence *ast.CreateSequenceNode, keyword string) error {
	start := p.previous.Start
	joined := keyword != "NO"
	option := strings.TrimPrefix(keyword, "NO")
	if !joined {
		p.skipWhitespace()
		if p.current.Type != lexer.TokenIdentifier {
			return ptaherr.At(p.current.Start, fmt.Errorf("expected a sequence option after NO"))
		}
		option = strings.ToUpper(p.current.Value)
		keyword += " " + option
		p.advance()
	}
	grammar := p.target.grammar.Statements
	switch {
	case option == "CACHE" && (joined && grammar.SequenceNoCache || !joined && grammar.SequenceNoCacheWords):
		sequence.SetCache(0)
	case keyword == "NOORDER" && grammar.SequenceNoOrder:
		return nil
	case joined == grammar.SequenceJoinedNegatives && option == "MINVALUE":
		sequence.MinValue = nil
	case joined == grammar.SequenceJoinedNegatives && option == "MAXVALUE":
		sequence.MaxValue = nil
	case joined == grammar.SequenceJoinedNegatives && option == "CYCLE":
		sequence.SetCycle(false)
	default:
		return ptaherr.At(start, fmt.Errorf("unsupported CREATE SEQUENCE option: %s", keyword))
	}
	return nil
}

func (p *Parser) applySequenceOwnedBy(sequence *ast.CreateSequenceNode) error {
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "BY"); err != nil {
		return fmt.Errorf("expected BY after OWNED: %w", err)
	}
	p.skipWhitespace()
	owner, err := p.parseColumnOwner()
	if err != nil {
		return err
	}
	if strings.EqualFold(owner, "NONE") {
		owner = "NONE"
	}
	sequence.SetOwnedBy(owner)
	return nil
}

// parseSignedInteger reads an optionally signed integer literal. The lexer
// emits numbers as identifiers and a leading '-' as an operator, so the sign
// has to be reassembled here. The digits are parsed with their sign, because
// the most negative 64-bit value, the MINVALUE a reader writes for a bigint
// sequence with the default range, has no positive counterpart.
func (p *Parser) parseSignedInteger() (int64, error) {
	sign := ""
	if p.current.MatchOperatorValue("-") {
		sign = "-"
		p.advance()
	} else if p.current.MatchOperatorValue("+") {
		p.advance()
	}
	if p.current.Type != lexer.TokenIdentifier {
		return 0, ptaherr.At(p.current.Start, fmt.Errorf("expected integer, got %s", p.current.Type))
	}
	value, err := strconv.ParseInt(sign+p.current.Value, 10, 64)
	if err != nil {
		return 0, ptaherr.At(p.current.Start, fmt.Errorf("invalid integer %q", sign+p.current.Value))
	}
	p.advance()
	return value, nil
}

// parseCreateRole parses CREATE ROLE name [WITH] [attribute ...].
func (p *Parser) parseCreateRole() (*ast.CreateRoleNode, error) {
	if err := p.expect(lexer.TokenIdentifier, "ROLE"); err != nil {
		return nil, err
	}
	p.skipWhitespace()
	if err := p.parseCreateRoleIfNotExists(); err != nil {
		return nil, err
	}

	name, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected role name: %w", err)
	}

	// ast.NewCreateRole defaults Inherit to true, matching PostgreSQL. A
	// rendered role always spells every attribute out, so the loop below
	// restates the default rather than relying on it.
	role := ast.NewCreateRole(name)
	if err := p.parseRoleOptions(role); err != nil {
		return nil, err
	}
	return role, nil
}

// parseCreateRoleIfNotExists reads the IF NOT EXISTS of a MySQL-family CREATE
// ROLE, which the MySQL-family renderer writes for every role. It changes
// nothing a schema file declares: the role exists after the statement either
// way. Without it, `CREATE ROLE IF NOT EXISTS r` read IF as the role's name,
// so the SQL `schema inspect` wrote for a server holding a role could not be
// read back (stokaro/ptah#3902). PostgreSQL has no such form and answers a
// syntax error, so there the guard is refused by name.
func (p *Parser) parseCreateRoleIfNotExists() error {
	if !p.current.MatchIdentifierValue("IF") {
		return nil
	}
	if p.dialect != "" && !p.target.grammar.Statements.RoleIfNotExists {
		return ptaherr.At(p.current.Start, fmt.Errorf("CREATE ROLE IF NOT EXISTS: %s takes no IF NOT EXISTS on CREATE ROLE", p.dialect))
	}
	if _, err := p.parseOptionalIfNotExists(); err != nil {
		return err
	}
	p.skipWhitespace()
	return nil
}

func (p *Parser) parseRoleOptions(role *ast.CreateRoleNode) error {
	for {
		p.skipWhitespace()
		if p.atStatementEnd() {
			return nil
		}
		if p.current.Type != lexer.TokenIdentifier {
			return ptaherr.At(p.current.Start, fmt.Errorf("unsupported CREATE ROLE option"))
		}
		keyword := strings.ToUpper(p.current.Value)
		p.advance()
		if err := p.applyRoleOption(role, keyword); err != nil {
			return err
		}
	}
}

func (p *Parser) applyRoleOption(role *ast.CreateRoleNode, keyword string) error {
	if applyRoleFlag(role, keyword) {
		return nil
	}
	switch keyword {
	case "WITH":
		return nil
	case "BYPASSRLS", "NOBYPASSRLS":
		role.BypassRLS = keyword == "BYPASSRLS"
		role.BypassRLSStated = true
		return nil
	case "CONNECTION":
		p.skipWhitespace()
		if err := p.expect(lexer.TokenIdentifier, "LIMIT"); err != nil {
			return fmt.Errorf("expected LIMIT after CONNECTION: %w", err)
		}
		p.skipWhitespace()
		limit, err := p.parseSignedInteger()
		if err != nil {
			return fmt.Errorf("expected integer after CONNECTION LIMIT: %w", err)
		}
		role.ConnectionLimit = &limit
		return pgroleaccess.CheckLimit(limit)
	case "VALID":
		p.skipWhitespace()
		if err := p.expect(lexer.TokenIdentifier, "UNTIL"); err != nil {
			return fmt.Errorf("expected UNTIL after VALID: %w", err)
		}
		p.skipWhitespace()
		stamp, err := p.stringConstant("the password expiration")
		if err != nil {
			return err
		}
		role.ValidUntil, err = pgroleaccess.Expiration(stamp)
		return err
	case "ENCRYPTED", "UNENCRYPTED":
		p.skipWhitespace()
		if err := p.expect(lexer.TokenIdentifier, "PASSWORD"); err != nil {
			return fmt.Errorf("expected PASSWORD after %s: %w", keyword, err)
		}
		return p.applyRolePassword(role)
	case "PASSWORD":
		return p.applyRolePassword(role)
	default:
		return ptaherr.At(p.current.Start, fmt.Errorf("unsupported CREATE ROLE option: %s", keyword))
	}
}

// applyRoleFlag sets the boolean role attributes, whose negative spellings are
// the NO-prefixed keywords PostgreSQL and Ptah's renderer both use.
func applyRoleFlag(role *ast.CreateRoleNode, keyword string) bool {
	switch keyword {
	case "LOGIN":
		role.SetLogin(true)
	case "NOLOGIN":
		role.SetLogin(false)
	case "SUPERUSER":
		role.SetSuperuser(true)
	case "NOSUPERUSER":
		role.SetSuperuser(false)
	case "CREATEDB":
		role.SetCreateDB(true)
	case "NOCREATEDB":
		role.SetCreateDB(false)
	case "CREATEROLE":
		role.SetCreateRole(true)
	case "NOCREATEROLE":
		role.SetCreateRole(false)
	case "INHERIT":
		role.SetInherit(true)
	case "NOINHERIT":
		role.SetInherit(false)
	case "REPLICATION":
		role.SetReplication(true)
	case "NOREPLICATION":
		role.SetReplication(false)
	default:
		return false
	}
	return true
}

// applyRolePassword reads a password: a string constant, or the reference to
// the variable Ptah writes the password from, `$PTAH_SECRET_...`, which a
// migration file Ptah generated holds in its place (see
// [rolepassword.Statement]). The reference is kept as the declared password,
// so a schema read from such a file names the same variable.
func (p *Parser) applyRolePassword(role *ast.CreateRoleNode) error {
	p.skipWhitespace()
	if _, named := rolepassword.Named(p.current.Value); named && p.current.Type == lexer.TokenIdentifier {
		role.SetPassword(p.current.Value)
		p.advance()
		return nil
	}
	password, err := p.stringConstant("the password")
	if err != nil {
		return err
	}
	role.SetPassword(password)
	return nil
}

// parseGrantStatement parses GRANT priv[, ...] ON [objtype] name[, ...] TO role[, ...]
// [WITH GRANT OPTION], where a routine target carries its argument types:
// ON FUNCTION name(argtypes). On a target that plans role memberships, a
// GRANT that names no object grants a role; see
// [Parser.parseGrantRoleMembership]. Another target reads every GRANT as a
// grant of privileges, so `GRANT CONNECT TO app` on SQL Server is refused
// where ON belongs rather than read as a role.
func (p *Parser) parseGrantStatement() (ast.Node, error) {
	if err := p.expect(lexer.TokenIdentifier, "GRANT"); err != nil {
		return nil, err
	}
	p.skipWhitespace()
	if p.targetHas(capability.RoleMembership) && !p.target.grammar.Forms.AlterRoleMember && p.grantsRoleMembership() {
		return p.parseGrantRoleMembership()
	}
	privileges, columns, err := p.parseObjectPrivileges("GRANT")
	if err != nil {
		return nil, err
	}
	targets, err := p.parseGrantTargets()
	if err != nil {
		return nil, err
	}
	if err := requireColumnTarget("GRANT", targets[0], columns); err != nil {
		return nil, err
	}
	if err := p.expect(lexer.TokenIdentifier, "TO"); err != nil {
		return nil, fmt.Errorf("expected TO after GRANT target: %w", err)
	}
	roles, err := p.parseGrantRoles()
	if err != nil {
		return nil, err
	}
	withOption, err := p.parseGrantOptionSuffix()
	if err != nil {
		return nil, err
	}
	// Expand PostgreSQL's Cartesian product so all consumers keep the same
	// single-object privilege representation.
	grants := &ast.StatementList{}
	for _, target := range targets {
		for _, role := range roles {
			grants.Statements = append(grants.Statements, ast.NewGrantPrivilege(role, target.objectType, target.objectName, privileges).
				SetArguments(target.arguments).SetColumns(columns).SetWithOption(withOption))
		}
	}
	return grants, nil
}

func (p *Parser) parseGrantTargets() ([]grantTarget, error) {
	target, err := p.parseGrantTarget("GRANT")
	if err != nil {
		return nil, err
	}
	targets := []grantTarget{target}
	p.skipWhitespace()
	for p.current.MatchOperatorValue(",") {
		if p.dialect != "" && !p.target.grammar.Statements.GrantTargetLists {
			return nil, ptaherr.At(p.current.Start, fmt.Errorf("GRANT target lists are not supported for %s", p.dialect))
		}
		p.advance()
		p.skipWhitespace()
		next, err := p.parseGrantObject("GRANT", target.objectType)
		if err != nil {
			return nil, err
		}
		targets = append(targets, next)
		p.skipWhitespace()
	}
	return targets, nil
}

func (p *Parser) parseGrantRoles() ([]string, error) {
	var roles []string
	for {
		p.skipWhitespace()
		role, err := p.expectGrantee()
		if err != nil {
			return nil, fmt.Errorf("expected grantee role: %w", err)
		}
		roles = append(roles, role)
		p.skipWhitespace()
		if !p.current.MatchOperatorValue(",") {
			return roles, nil
		}
		p.advance()
	}
}

// parseRevokeStatement parses REVOKE [GRANT OPTION FOR] priv[, ...] ON
// [objtype] name FROM role [RESTRICT].
//
// Three forms PostgreSQL accepts are refused, each because its effect reaches
// past what one statement in a desired-state file can say: CASCADE also revokes
// whatever the role granted onward, GRANTED BY names a grantor the model does
// not key grants by, and a grantee list would be read as its first name.
func (p *Parser) parseRevokeStatement() (*ast.RevokePrivilegeNode, error) {
	if err := p.expect(lexer.TokenIdentifier, "REVOKE"); err != nil {
		return nil, err
	}
	p.skipWhitespace()
	if p.current.MatchIdentifierValue("ADMIN") && p.nextIsWord("OPTION") {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("%w: REVOKE ADMIN OPTION FOR a role", ptaherr.ErrUnsupportedFeature))
	}
	grantOptionFor, onObject, err := p.parseRevokeGrantOptionForPrefix()
	if err != nil {
		return nil, err
	}
	p.skipWhitespace()

	// MySQL's REVOKE GRANT OPTION ON t takes the option of every privilege
	// on t, which is what GRANT OPTION FOR ALL says.
	privileges, columns := []string{"ALL"}, []string(nil)
	if !onObject {
		privileges, columns, err = p.parseObjectPrivileges("REVOKE")
		if err != nil {
			return nil, err
		}
	}

	target, err := p.parseGrantTarget("REVOKE")
	if err != nil {
		return nil, err
	}
	if err := requireColumnTarget("REVOKE", target, columns); err != nil {
		return nil, err
	}

	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "FROM"); err != nil {
		return nil, fmt.Errorf("expected FROM after REVOKE target: %w", err)
	}
	p.skipWhitespace()
	role, err := p.expectGrantee()
	if err != nil {
		return nil, fmt.Errorf("expected grantee role: %w", err)
	}
	if err := p.parseRevokeSuffix(); err != nil {
		return nil, err
	}

	revoke := ast.NewRevokePrivilege(role, target.objectType, target.objectName, privileges).
		SetArguments(target.arguments).
		SetColumns(columns)
	return revoke.SetGrantOptionFor(grantOptionFor), nil
}

// parseDenyStatement parses T-SQL's DENY priv[, ...] [(columns)] ON target TO
// grantee[, ...], on a dialect whose grammar has it
// ([descriptor.StatementForms.Deny]). It reads the privileges and the target
// as GRANT does, and gives one node per grantee.
//
// Two forms T-SQL accepts are refused. CASCADE also denies the privileges to
// whoever the grantee granted them to, which a desired-state file cannot see.
// AS names the principal the DENY runs as, which grants are not keyed by here.
// A DENY with no ON denies a permission on the database, which is refused as
// the GRANT of one is.
func (p *Parser) parseDenyStatement() (ast.Node, error) {
	if err := p.expect(lexer.TokenIdentifier, "DENY"); err != nil {
		return nil, err
	}
	p.skipWhitespace()
	privileges, columns, err := p.parseObjectPrivileges("DENY")
	if err != nil {
		return nil, err
	}
	target, err := p.parseGrantTarget("DENY")
	if err != nil {
		return nil, err
	}
	if err := requireColumnTarget("DENY", target, columns); err != nil {
		return nil, err
	}
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "TO"); err != nil {
		return nil, fmt.Errorf("expected TO after DENY target: %w", err)
	}
	roles, err := p.parseGrantRoles()
	if err != nil {
		return nil, err
	}
	p.skipWhitespace()
	switch {
	case p.current.MatchIdentifierValue("CASCADE"):
		return nil, ptaherr.At(p.current.Start, unsupportedPrivilegef(
			"DENY ... CASCADE is not supported: it also denies the privileges to whoever the grantee granted "+
				"them to, which a desired-state file cannot see"))
	case p.current.MatchIdentifierValue("AS"):
		return nil, ptaherr.At(p.current.Start, unsupportedPrivilegef(
			"DENY ... AS is not supported: grants are not keyed by grantor here"))
	}
	denies := &ast.StatementList{}
	for _, role := range roles {
		denies.Statements = append(denies.Statements,
			ast.NewDenyPrivilege(role, target.objectType, target.objectName, privileges).SetColumns(columns))
	}
	return denies, nil
}

// parseRevokeSuffix reads what may follow the grantee of a REVOKE. RESTRICT is
// PostgreSQL's default and changes nothing; see [Parser.parseRevokeStatement]
// for the rest.
func (p *Parser) parseRevokeSuffix() error {
	p.skipWhitespace()
	switch {
	case p.current.MatchOperatorValue(","):
		return ptaherr.At(p.current.Start, fmt.Errorf(
			"REVOKE names one grantee here, not a list: write one statement per role"))
	case p.current.MatchIdentifierValue("GRANTED"):
		return ptaherr.At(p.current.Start, unsupportedPrivilegef(
			"REVOKE ... GRANTED BY is not supported: grants are not keyed by grantor here"))
	case p.current.MatchIdentifierValue("CASCADE"):
		return ptaherr.At(p.current.Start, unsupportedPrivilegef(
			"REVOKE ... CASCADE is not supported: it also revokes what the role granted onward, "+
				"which a desired-state file cannot see"))
	case p.current.MatchIdentifierValue("RESTRICT"):
		p.advance()
	}
	return nil
}

// parseObjectPrivileges reads the privilege list of a GRANT or REVOKE on an
// object, with ON consumed, and the column list its privileges are limited to.
//
// ALL PRIVILEGES names ALL. A privilege may name columns, such as UPDATE
// (a, b). Each privilege must name the same column list because the common
// operation carries one list; a different list is refused.
func (p *Parser) parseObjectPrivileges(statement string) (privileges, columns []string, err error) {
	for {
		p.skipWhitespace()
		privilege, err := p.expectIdentifier()
		if err != nil {
			return nil, nil, fmt.Errorf("expected privilege name: %w", err)
		}
		privilege = p.readPrivilegeWords(strings.ToUpper(privilege))
		if statement == "REVOKE" && privilege == "GRANT" && p.grantOptionPrivilege() && p.current.MatchIdentifierValue("OPTION") {
			return nil, nil, ptaherr.At(p.current.Start, errGrantOptionBesidePrivileges)
		}
		if privilege == "ALL" && p.current.MatchIdentifierValue("PRIVILEGES") {
			p.advance()
			p.skipWhitespace()
		}
		start := p.current.Start
		named, err := p.parsePrivilegeColumns(statement)
		if err != nil {
			return nil, nil, err
		}
		if len(privileges) > 0 && !slices.Equal(named, columns) {
			return nil, nil, ptaherr.At(start, fmt.Errorf(
				"%s names a different column list for %s: one statement here limits all of its "+
					"privileges to the same columns, so write one statement per column list", statement, privilege))
		}
		columns = named
		privileges = append(privileges, privilege)
		if p.current.MatchOperatorValue(",") {
			p.advance()
			continue
		}
		if p.current.MatchIdentifierValue("ON") {
			p.advance()
			return privileges, columns, nil
		}
		if statement == "REVOKE" && p.current.MatchIdentifierValue("FROM") && p.targetHas(capability.RoleMembership) {
			return nil, nil, ptaherr.At(p.current.Start, fmt.Errorf("%w: REVOKE role membership", ptaherr.ErrUnsupportedFeature))
		}
		return nil, nil, ptaherr.At(p.current.Start, fmt.Errorf("expected ',' or ON in %s privileges", statement))
	}
}

// readPrivilegeWords returns the longest privilege name of more than one word
// in the target's grammar that first and the words after it spell, and leaves
// the cursor at the token after its last word. Where no listed name begins
// with first and the next word, it returns first, so on a target whose grammar
// lists none a second word is refused by the caller. A quoted first word keeps
// its quotes and begins no listed name.
//
// The words are matched on a copy of the lexer before any is consumed, because
// a word may begin a longer name it does not finish: MySQL's CREATE TEMPORARY
// is no privilege, and CREATE is.
func (p *Parser) readPrivilegeWords(first string) string {
	p.skipWhitespace()
	names := p.target.grammar.Forms.MultiWordPrivileges
	spelled, longest, words := first, first, 0
	scan := *p.lexer
	for token, read := p.current, 1; token.Type == lexer.TokenIdentifier; token, read = nextSignificantToken(&scan), read+1 {
		spelled += " " + strings.ToUpper(token.Value)
		if !slices.ContainsFunc(names, func(name string) bool { return strings.HasPrefix(name+" ", spelled+" ") }) {
			break
		}
		if slices.Contains(names, spelled) {
			longest, words = spelled, read
		}
	}
	for range words {
		p.advance()
		p.skipWhitespace()
	}
	return longest
}

// parsePrivilegeColumns reads the column list that may follow a privilege
// name, and returns nil when there is none.
func (p *Parser) parsePrivilegeColumns(statement string) ([]string, error) {
	if !p.current.MatchOperatorValue("(") {
		return nil, nil
	}
	p.advance()
	var columns []string
	for {
		p.skipWhitespace()
		column, err := p.expectIdentifier()
		if err != nil {
			return nil, fmt.Errorf("expected column name in %s privilege columns: %w", statement, err)
		}
		columns = append(columns, column)
		p.skipWhitespace()
		if p.current.MatchOperatorValue(",") {
			p.advance()
			continue
		}
		if p.current.MatchOperatorValue(")") {
			p.advance()
			p.skipWhitespace()
			return columns, nil
		}
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected ',' or ')' in %s privilege columns", statement))
	}
}

// requireColumnTarget refuses a column list on a target that has no columns.
// PostgreSQL accepts one only on a table, a view or a foreign table, which a
// grant here names as a TABLE.
func requireColumnTarget(statement string, target grantTarget, columns []string) error {
	if len(columns) == 0 || target.objectType == "TABLE" {
		return nil
	}
	return fmt.Errorf("%s names columns on %s %s: column privileges apply to a table", statement,
		target.objectType, target.objectName)
}

// grantObjectTypes are the GRANT target kinds Ptah models. A GRANT that omits
// the keyword entirely targets a table, which is PostgreSQL's own default.
var grantObjectTypes = map[string]bool{
	"TABLE": true, "SCHEMA": true, "SEQUENCE": true,
	"FUNCTION": true, "PROCEDURE": true, "ROUTINE": true,
}

// grantRoutineTypes are the target kinds whose identity includes argument
// types.
var grantRoutineTypes = map[string]bool{"FUNCTION": true, "PROCEDURE": true, "ROUTINE": true}

// grantTarget is the object a GRANT or REVOKE names.
type grantTarget struct {
	objectType string
	objectName string
	arguments  string
}

func (p *Parser) refuseUnmodeledGrantTarget(statement, keyword string) error {
	// A word immediately before TO or FROM is the table's name.
	if !p.target.grammar.Statements.SearchPath || p.nextIsWord("TO") || p.nextIsWord("FROM") {
		return nil
	}
	switch keyword {
	case "TYPE", "DOMAIN", "DATABASE", "LANGUAGE", "TABLESPACE", "LARGE", "FOREIGN", "PARAMETER":
		if keyword == "FOREIGN" && p.nextIsWord("SERVER") {
			keyword = "FOREIGN SERVER"
		}
		return ptaherr.At(p.current.Start, fmt.Errorf("%w: %s ON %s", ptaherr.ErrUnsupportedFeature, statement, keyword))
	}
	return nil
}

// parseGrantTarget reads the object after ON.
//
// A routine target must name its argument types. PostgreSQL resolves a bare
// name when exactly one routine carries it, which is a fact about the database
// at the moment the statement runs; a desired-state file is read without one,
// so the grant could not be tied to a routine and is refused instead. The
// ALL ... IN SCHEMA form is refused for the same reason: it grants on whatever
// objects exist when it runs, and a file cannot say which those are.
func (p *Parser) parseGrantTarget(statement string) (grantTarget, error) {
	p.skipWhitespace()
	target := grantTarget{objectType: "TABLE"}
	if p.current.MatchIdentifierValue("ALL") {
		return grantTarget{}, ptaherr.At(p.current.Start, unsupportedPrivilegef(
			"%s ... ON ALL ... IN SCHEMA is not supported: it applies to the objects that exist "+
				"when it runs, so name each object instead", statement))
	}
	if p.databaseWildcardFollows() {
		return p.parseDatabaseWildcard(statement)
	}
	if p.target.grammar.Statements.DatabaseWildcards && p.current.MatchOperatorValue("*") {
		// A bare * names the database the session selected: the database the
		// schema is applied to, whatever its name.
		p.advance()
		return grantTarget{objectType: "DATABASE"}, nil
	}
	if p.current.Type == lexer.TokenIdentifier {
		keyword := strings.ToUpper(p.current.Value)
		if err := p.refuseUnmodeledGrantTarget(statement, keyword); err != nil {
			return grantTarget{}, err
		}
		if grantObjectTypes[keyword] {
			target.objectType = keyword
			p.advance()
			p.skipWhitespace()
			if err := p.readGrantClassQualifier(statement, keyword); err != nil {
				return grantTarget{}, err
			}
		}
	}
	return p.parseGrantObject(statement, target.objectType)
}

// databaseWildcardFollows reports whether the target's grammar names a
// database as `db.*` and the cursor is at a name such a target spells.
func (p *Parser) databaseWildcardFollows() bool {
	if !p.target.grammar.Statements.DatabaseWildcards {
		return false
	}
	scan := *p.lexer
	dot, star := nextSignificantToken(&scan), nextSignificantToken(&scan)
	return dot.MatchOperatorValue(".") && star.MatchOperatorValue("*")
}

// parseDatabaseWildcard reads `db.*`, which grants on every table of the
// database db, as a target on the database. `*.*` names every database,
// which no schema declares, and is refused by name. A bare `*`, which names
// the database the session selected, is read by [Parser.parseGrantTarget].
func (p *Parser) parseDatabaseWildcard(statement string) (grantTarget, error) {
	if p.current.MatchOperatorValue("*") {
		return grantTarget{}, ptaherr.At(p.current.Start, fmt.Errorf(
			"%s ON *.* names every database, and a schema describes one database: run it outside the schema", statement))
	}
	database, err := p.expectIdentifier()
	if err != nil {
		return grantTarget{}, fmt.Errorf("expected %s database name: %w", statement, err)
	}
	for range 2 {
		p.skipWhitespace()
		p.advance()
	}
	return grantTarget{objectType: "SCHEMA", objectName: mysqlgrants.LiteralDatabaseName(database)}, nil
}

// readGrantClassQualifier reads the `::` that may follow an object kind the
// target's grammar names as a class, as T-SQL's `ON SCHEMA::app` does. A kind
// it does not name is left for the object name to follow, and a `::` there is
// refused as a name that does not begin. A `::` with no name after it is
// refused by name: the TO or FROM that follows would be read as the name.
func (p *Parser) readGrantClassQualifier(statement, kind string) error {
	if !slices.Contains(p.target.grammar.Forms.GrantClasses, kind) || !p.current.MatchOperatorValue(":") {
		return nil
	}
	start := p.current.Start
	p.advance()
	if !p.current.MatchOperatorValue(":") {
		return ptaherr.At(start, fmt.Errorf("expected '::' after %s in %s target", kind, statement))
	}
	p.advance()
	p.skipWhitespace()
	if p.current.Type != lexer.TokenIdentifier || p.current.MatchIdentifierValue("TO") || p.current.MatchIdentifierValue("FROM") {
		return ptaherr.At(p.current.Start, fmt.Errorf("%s ON %s:: names no %s: write its name after the '::'", statement, kind, strings.ToLower(kind)))
	}
	return nil
}

func (p *Parser) parseGrantObject(statement, objectType string) (grantTarget, error) {
	target := grantTarget{objectType: objectType}
	byName := p.dialect != "" && p.target.grammar.Statements.RoutineGrantsByName
	if byName && objectType == "ROUTINE" {
		return grantTarget{}, ptaherr.At(p.current.Start, fmt.Errorf(
			"%s ... ON ROUTINE: %s names a routine as FUNCTION or PROCEDURE: write ON FUNCTION or ON PROCEDURE",
			statement, p.dialect))
	}
	objectName, err := p.parseGrantObjectName(statement, objectType)
	if err != nil {
		return grantTarget{}, err
	}
	target.objectName = objectName
	if !grantRoutineTypes[target.objectType] {
		return target, nil
	}
	p.skipWhitespace()
	if byName {
		if p.current.MatchOperatorValue("(") {
			return grantTarget{}, ptaherr.At(p.current.Start, fmt.Errorf(
				"%s ... ON %s %s(...): %s names a routine by its name alone: leave out the argument list",
				statement, target.objectType, objectName, p.dialect))
		}
		return target, nil
	}
	if !p.current.MatchOperatorValue("(") {
		return grantTarget{}, ptaherr.At(p.current.Start, fmt.Errorf(
			"%s ... ON %s %s needs the argument types, as in %s(uuid): a routine's identity "+
				"includes them", statement, target.objectType, objectName, objectName))
	}
	arguments, err := p.collectParenthesizedBody(strings.ToLower(target.objectType) + " arguments")
	if err != nil {
		return grantTarget{}, err
	}
	target.arguments = arguments
	return target, nil
}

func (p *Parser) parseGrantOptionSuffix() (bool, error) {
	p.skipWhitespace()
	if !p.current.MatchIdentifierValue("WITH") {
		return false, nil
	}
	p.advance()
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "GRANT"); err != nil {
		return false, fmt.Errorf("expected GRANT after WITH: %w", err)
	}
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "OPTION"); err != nil {
		return false, fmt.Errorf("expected OPTION after WITH GRANT: %w", err)
	}
	return true, nil
}

// parseRevokeGrantOptionForPrefix reads the optional GRANT OPTION FOR prefix,
// which leaves the privilege and takes away the right to pass it on. No
// PostgreSQL privilege is spelled GRANT, so the keyword at this position can
// only open the prefix.
//
// On a target whose REVOKE names GRANT OPTION as a privilege
// ([descriptor.StatementGrammar.GrantOptionPrivilege]), GRANT OPTION ON is
// that privilege: onObject reports it, with the ON read, and the statement
// takes the option of every privilege on the object. GRANT OPTION beside
// other privileges is refused, since one node cannot say both.
func (p *Parser) parseRevokeGrantOptionForPrefix() (prefix, onObject bool, err error) {
	p.skipWhitespace()
	if !p.current.MatchIdentifierValue("GRANT") {
		return false, false, nil
	}
	p.advance()
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "OPTION"); err != nil {
		return false, false, fmt.Errorf("expected OPTION after REVOKE GRANT: %w", err)
	}
	p.skipWhitespace()
	if p.grantOptionPrivilege() {
		if p.current.MatchIdentifierValue("ON") {
			p.advance()
			return true, true, nil
		}
		if p.current.MatchOperatorValue(",") {
			return false, false, ptaherr.At(p.current.Start, errGrantOptionBesidePrivileges)
		}
	}
	if err := p.expect(lexer.TokenIdentifier, "FOR"); err != nil {
		return false, false, fmt.Errorf("expected FOR after REVOKE GRANT OPTION: %w", err)
	}
	return true, false, nil
}

// errGrantOptionBesidePrivileges refuses a MySQL REVOKE that names GRANT
// OPTION in a list with other privileges.
var errGrantOptionBesidePrivileges = errors.New(
	"REVOKE names GRANT OPTION beside other privileges; write REVOKE GRANT OPTION ON ... FROM ... " +
		"as a statement of its own")

// grantOptionPrivilege reports whether the target's REVOKE names GRANT OPTION
// as a privilege; see [descriptor.StatementGrammar.GrantOptionPrivilege].
func (p *Parser) grantOptionPrivilege() bool {
	return p.dialect != "" && p.target.grammar.Statements.GrantOptionPrivilege
}

// parseCreateMaterializedView parses
// CREATE MATERIALIZED VIEW [IF NOT EXISTS] name [WITH (...)] AS <query>, and
// the owners' clauses between the name and AS, such as ClickHouse's REFRESH
// schedule and storage clause. The WITH list is PostgreSQL's storage
// parameters; see [Parser.parseRelationOptions].
func (p *Parser) parseCreateMaterializedView() (*ast.CreateMaterializedViewNode, error) {
	if err := p.expect(lexer.TokenIdentifier, "MATERIALIZED"); err != nil {
		return nil, err
	}
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "VIEW"); err != nil {
		return nil, fmt.Errorf("expected VIEW after MATERIALIZED: %w", err)
	}
	p.skipWhitespace()
	ifNotExists, err := p.parseOptionalIfNotExists()
	if err != nil {
		return nil, err
	}
	p.skipWhitespace()

	name, err := p.parseCreatedName("materialized view name", pathRelation)
	if err != nil {
		return nil, err
	}
	p.skipWhitespace()
	node := ast.NewCreateMaterializedView(name)
	node.IfNotExists = ifNotExists
	p.claimOwnerViewClauses(sqlext.ViewClause, "materialized view", name, &node.Facets)
	// An engine may own typed column declarations at this position.
	columns, err := p.parseViewColumnAliases()
	if err != nil {
		return nil, err
	}
	if node.Options, err = p.parseRelationOptions("materialized view"); err != nil {
		return nil, err
	}
	if err := p.expect(lexer.TokenIdentifier, "AS"); err != nil {
		return nil, fmt.Errorf("expected AS after materialized view name: %w", err)
	}

	bodyStart := p.current.Start
	body := p.collectStatementBody()
	if strings.TrimSpace(body) == "" {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected materialized view body after AS"))
	}
	if body, err = p.bodyOnPath(bodyStart, body); err != nil {
		return nil, err
	}
	body, err = viewcolumns.WithAliases(body, p.dialect, columns)
	if err != nil {
		return nil, fmt.Errorf("materialized view %s: %w", name, err)
	}
	return node.SetBody(body), nil
}

// schemaOnPath is the schema of a name parseSchemaQualifiedName split, with
// the schema the path selected for a name written without one; see
// [Parser.onPath].
func (p *Parser) schemaOnPath(start int, schema string) (string, error) {
	if schema != "" {
		return schema, nil
	}
	parts, err := p.onPath(start, []string{""})
	if err != nil || len(parts) == 1 {
		return "", err
	}
	return parts[0], nil
}

// createdSchemaOnPath is [Parser.schemaOnPath] for the relation a statement
// creates, name its last part: after a path of several schemas, a name
// written without a schema takes the schema the server creates it in, and the
// relation is recorded for a later name of one part to find. See
// [Parser.createdOnPath].
func (p *Parser) createdSchemaOnPath(start int, schema, name string) (string, error) {
	parts := []string{name}
	if schema != "" {
		parts = []string{schema, name}
	}
	parts, err := p.createdOnPath(start, parts, pathRelation)
	if err != nil || len(parts) == 1 {
		return "", err
	}
	return strings.Join(parts[:len(parts)-1], "."), nil
}

// parseSchemaQualifiedName splits a possibly qualified name into its schema
// prefix and its final part, for the nodes that keep the two apart.
func (p *Parser) parseSchemaQualifiedName(label string) (schema, name string, err error) {
	parts, err := p.parseIdentifierParts(label)
	if err != nil {
		return "", "", err
	}
	schema, name = splitLastPart(parts)
	return schema, name, nil
}

// splitLastPart keeps dots inside a quoted name in their original part.
func splitLastPart(parts []string) (schema, name string) {
	return strings.Join(parts[:len(parts)-1], "."), parts[len(parts)-1]
}

// Preserve the grant diagnostic for schema readers. Lint classifies it by
// identity, since a valid privilege outside the model is a coverage gap.
type unsupportedPrivilege string

func (e unsupportedPrivilege) Error() string        { return string(e) }
func (e unsupportedPrivilege) Is(target error) bool { return target == ptaherr.ErrUnsupportedFeature }

func unsupportedPrivilegef(format string, args ...any) error {
	return unsupportedPrivilege(fmt.Sprintf(format, args...))
}
