package ast

// SetRoleAccessOperation alters a role's row security, session limit or
// password expiration. Omitted values leave the role's attributes alone.
type SetRoleAccessOperation struct {
	BypassRLS       *bool
	ConnectionLimit *int64
	ValidUntil      string
}

// GetOperationType identifies a role attribute change.
func (*SetRoleAccessOperation) GetOperationType() string { return "SET_ROLE_ACCESS" }
