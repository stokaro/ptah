package atlashcl

// References in grants, policies and memberships must all select the login role.
func (p *parser) matchesReference(root, kind string) bool {
	return root == kind || kind == "role" && root == "user" && p.postgresTypeNames()
}
