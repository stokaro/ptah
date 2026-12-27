package schemaprep

import (
	_ "embed" // postgresFunctionList is the embedded list of pg_catalog function names.
	"strings"
)

// postgresFunctionList is postgres_functions.txt: a header of comment lines
// opened with #, then one function name per line.
//
//go:embed postgres_functions.txt
var postgresFunctionList string

// postgresFunctionNames is the set postgresFunctionList lists.
var postgresFunctionNames = func() map[string]struct{} {
	names := make(map[string]struct{})
	for line := range strings.Lines(postgresFunctionList) {
		line = strings.TrimSpace(line)
		if line != "" && !strings.HasPrefix(line, "#") {
			names[line] = struct{}{}
		}
	}
	return names
}()

// NamesBuiltInFunction reports whether pg_catalog holds a function named
// name on the target, name being the name the server stores: unquoted and
// folded as the server folds a bare name. It answers false on a target whose
// built-in names are not modeled.
//
// The names are those of PostgreSQL 17, 18 and 19 together, and are read on
// every target of the PostgreSQL family; a function only CockroachDB or
// YugabyteDB carries is not among them. The arguments a function takes are not
// compared: which of two functions of one name a call binds depends on the
// types of the call's arguments, which a reader of the text does not know.
func NamesBuiltInFunction(dialect, name string) bool {
	if !describe(dialect).preparation.PostgresBuiltInTypes {
		return false
	}
	_, found := postgresFunctionNames[name]
	return found
}
