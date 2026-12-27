package catalog

// TypeAccess is who owns a type of the database and who else may use it, as a
// read reports it. Nothing compares it and no document records it: a plan that
// drops a type and creates it again reads it to give the new one back to its
// owner, with the privileges of the old one.
type TypeAccess struct {
	// Owner is the role that owns the type, as the server stores its name.
	Owner string `json:"owner"`
	// OwnerWithheld reports that the role the read ran as may not give a type to
	// Owner: the server asks for the right to set that role, and for its CREATE on
	// the schema.
	OwnerWithheld bool `json:"owner_withheld,omitempty"`
	// Changed reports a type whose privileges somebody changed. PostgreSQL lets
	// every role use any other type, and Usage is empty for one.
	Changed bool `json:"changed,omitempty"`
	// Usage are the roles beside the owner that hold USAGE on a changed type.
	Usage []TypeGrant `json:"usage,omitempty"`
	// Unlisted reports a server that keeps no list of the roles that may use a
	// type, so Changed and Usage say nothing.
	Unlisted bool `json:"unlisted,omitempty"`
}

// TypeGrant is one grant of USAGE on a type.
type TypeGrant struct {
	// Grantee is the role that holds the privilege, empty for PUBLIC.
	Grantee string `json:"grantee"`
	// Grantable reports WITH GRANT OPTION.
	Grantable bool `json:"grantable,omitempty"`
}
