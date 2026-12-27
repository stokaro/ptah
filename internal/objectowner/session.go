package objectowner

import (
	"slices"
	"strings"
)

// ActsAsARole reports whether one of statements makes its session act as
// another role, as a plan does for a statement on an object it has given away.
// The statements after it then belong to that session: a connection pool could
// send the next one on another connection, as another role.
func ActsAsARole(statements []string) bool {
	return slices.ContainsFunc(statements, func(statement string) bool {
		words := strings.Fields(statement)
		return len(words) > 2 && strings.EqualFold(words[0], "SET") && strings.EqualFold(words[1], "ROLE")
	})
}
