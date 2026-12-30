package atlashcl

import (
	"github.com/hashicorp/hcl/v2/hclsyntax"

	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
)

func (p *parser) databaseUsers() bool {
	target, ok := platform.Lookup(p.dialect)
	return ok && target.Grammar.Forms.DatabaseUsers
}

func (p *parser) parseDatabaseUser(block *hclsyntax.Block) error {
	name, err := p.objectName(block, block.Type)
	if err != nil {
		return err
	}
	if err := p.rejectNestedBlocksExcept(block, "user", roleMembershipBlock); err != nil {
		return err
	}
	if err := p.rejectUnsupportedAttrs(block, map[string]bool{"login_name": true, "member_of": true}, "user"); err != nil {
		return err
	}
	login, err := p.stringAttr(block, "login_name", "user")
	if err != nil {
		return err
	}
	if _, stated := block.Body.Attributes["login_name"]; stated && login == "" {
		return p.blockError(block, "user login_name requires the name of an existing login")
	}
	groups, err := p.rawListAttr(block, "member_of")
	if err != nil {
		return err
	}
	groups, opts, err := p.parseRoleMemberships(block, groups)
	if err != nil {
		return err
	}
	_, written := block.Body.Attributes["member_of"]
	p.db.Roles = append(p.db.Roles, schemamodel.Role{Name: name, DatabaseUser: true, LoginName: login, Inherit: true, MemberOf: groups, MemberOptions: opts, MemberOfStated: written && len(groups) == 0})
	return nil
}

// References in grants, policies and memberships all select a declared principal.
func (p *parser) matchesReference(root, kind string) bool {
	return root == kind || kind == "role" && root == "user" && (p.postgresTypeNames() || p.databaseUsers())
}
