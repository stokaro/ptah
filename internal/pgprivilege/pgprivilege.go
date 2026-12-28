// Package pgprivilege says what the PostgreSQL privilege keyword ALL names on
// each kind of object a grant can target.
//
// The answer is needed in two places that have to agree: the SQL schema reader
// expands ALL when it folds GRANT and REVOKE statements, and the grant
// comparator decides whether a declared ALL is held by the privileges a
// catalog read reports, one row per privilege. Both ask here.
//
// The lists are measured with aclexplode after GRANT ALL on each kind. A
// table's ALL depends on the server version: PostgreSQL 17 added MAINTAIN, and
// PostgreSQL 16 refuses the word (`unrecognized privilege type "maintain"`).
// So [All] names every privilege ALL grants on the newest release, and
// [Portable] names the ones every supported release grants.
package pgprivilege

import (
	"fmt"
	"strings"

	"ptah.run/core/ptaherr"
)

// all is what ALL names for each target kind on PostgreSQL 17 and later. The
// plural keys are the object classes of ALTER DEFAULT PRIVILEGES, which name
// the same lists for the objects they cover.
var all = map[string][]string{
	"TABLE":     {"SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER", "MAINTAIN"},
	"SCHEMA":    {"USAGE", "CREATE"},
	"SEQUENCE":  {"USAGE", "SELECT", "UPDATE"},
	"FUNCTION":  {"EXECUTE"},
	"PROCEDURE": {"EXECUTE"},
	"ROUTINE":   {"EXECUTE"},
	"TABLES":    {"SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER", "MAINTAIN"},
	"SEQUENCES": {"USAGE", "SELECT", "UPDATE"},
	"FUNCTIONS": {"EXECUTE"},
	"ROUTINES":  {"EXECUTE"},
	"TYPES":     {"USAGE"},
	"SCHEMAS":   {"USAGE", "CREATE"},
	// LARGE OBJECTS is an object class of ALTER DEFAULT PRIVILEGES on
	// PostgreSQL 18 and later, and of the global form only.
	"LARGE OBJECTS": {"SELECT", "UPDATE"},
}

// versionDependent are the privileges some supported release does not have.
var versionDependent = map[string]bool{"MAINTAIN": true}

// All returns every privilege ALL names on objectType, the keyword a grant
// uses for its target, in any case. It returns nil for a kind it does not
// know, and a new slice each time.
func All(objectType string) []string {
	return append([]string(nil), all[strings.ToUpper(strings.TrimSpace(objectType))]...)
}

// Portable returns the privileges ALL names on objectType on every supported
// PostgreSQL release: [All] without the ones a release added. A role holding
// these holds ALL as far as a comparison that cannot see the server version
// can tell.
func Portable(objectType string) []string {
	var portable []string
	for _, privilege := range All(objectType) {
		if !versionDependent[privilege] {
			portable = append(portable, privilege)
		}
	}
	return portable
}

// NamesAll reports whether privileges say ALL on objectType: the keyword
// itself, or every privilege [All] names on it, in any case. The SQL schema
// reader spells a REVOKE ALL as that list, and a caller that renders the
// statement again or compares it with a catalog that recorded ALL needs the
// two spellings to be one.
func NamesAll(objectType string, privileges []string) bool {
	named := make(map[string]bool, len(privileges))
	for _, privilege := range privileges {
		named[strings.ToUpper(strings.TrimSpace(privilege))] = true
	}
	if named["ALL"] {
		return true
	}
	every := All(objectType)
	if len(every) == 0 {
		return false
	}
	for _, privilege := range every {
		if !named[privilege] {
			return false
		}
	}
	return true
}

// RoleKeyword reports whether a decoded grantee names a PostgreSQL keyword.
// SQL readers canonicalize unquoted keywords. Folding a decoded name here
// would turn a grant to "Public" into a grant to every role.
func RoleKeyword(name string) bool {
	switch name {
	case "PUBLIC", "CURRENT_ROLE", "CURRENT_USER", "SESSION_USER":
		return true
	default:
		return false
	}
}

// SQLRole keeps a role name distinct from a keyword after SQL identifier
// folding. The grant model has no quote marker, so a quoted name identical
// to the stored keyword cannot be represented safely.
func SQLRole(name, spelling string) (string, error) {
	quoted := strings.HasPrefix(strings.TrimSpace(spelling), `"`)
	if quoted && RoleKeyword(name) {
		return "", fmt.Errorf("%w: quoted role %q matches a PostgreSQL role keyword", ptaherr.ErrUnsupportedFeature, name)
	}
	if key := strings.ToUpper(name); !quoted && RoleKeyword(key) {
		return key, nil
	}
	return name, nil
}
