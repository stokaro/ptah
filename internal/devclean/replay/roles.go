package replay

// RoleGuard is the part of a [Guard] that reads a whole migration file, or a
// whole plan, for the statements with which it acts as the owner of an object
// it has given away.
//
// [Guard.Validate] reads one statement, and a statement alone cannot tell a
// role change that the file takes back from one it leaves on the session.
//
// It is a [Rewriter] because a replay runs no role change at all: Rewrite
// gives each such statement a form that does nothing, and the statements
// between them run as the role of the replay. So what this reading accepts
// cannot take the replay to another role.
type RoleGuard interface {
	Rewriter
	// RoleStatements reads statements, in order, and returns the indexes of
	// the role changes it accounts for in full. Each of them is accepted
	// without [Guard.Validate] reading it, and every other statement, a role
	// change it does not account for among them, is still validated.
	RoleStatements(statements []string) []int
}
