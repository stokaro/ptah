// Package chgrants names the privileges a cleanup of a ClickHouse dev
// database needs on that database. The realm cleanup checks them before it
// drops anything, and the replay's session check proves them before the run
// creates anything. The two read one statement: a session check that proved
// fewer privileges would let a run create what its cleanup cannot drop. A
// server without CHECK GRANT is checked through the statements SHOW GRANTS
// prints, which this package reads too.
package chgrants

import (
	"slices"
	"strings"
)

// Cleanup lists, as CHECK GRANT spells them, the privileges that dropping
// every table, view and dictionary of a database needs: seeing the database
// and its tables, and dropping each kind of object.
const Cleanup = "SHOW DATABASES, SHOW TABLES, DROP TABLE, DROP VIEW, DROP DICTIONARY"

// CheckCleanup is the CHECK GRANT of [Cleanup] on every object of the
// database that quotedDatabase names, already quoted as an identifier. The
// server answers 1 where the session holds each privilege and 0 otherwise.
// ClickHouse 24.11 is the first release with the statement.
func CheckCleanup(quotedDatabase string) string {
	return "CHECK GRANT " + Cleanup + " ON " + quotedDatabase + ".*"
}

// Dropped lists the privileges of [Cleanup] that a server without CHECK GRANT
// is checked for through the grant statements SHOW GRANTS prints
// ([MissingDrops]). The server grants SHOW DATABASES and SHOW TABLES on a
// database with any other privilege on it, so they need no statement of
// their own.
var Dropped = []string{"DROP TABLE", "DROP VIEW", "DROP DICTIONARY"}

// MissingDrops returns, in the order of [Dropped], the privileges that the
// grant statements lines, as SHOW GRANTS prints them for a user and for each
// of its enabled roles, do not give on every object of database. A privilege
// is given by a GRANT on `*.*`, on database.*, or on a database pattern that
// ends with * and matches database, naming the privilege itself, DROP or ALL.
// A REVOKE of the privilege, DROP or ALL on any object of database, or on
// every database, takes it away again: the cleanup drops every object there,
// so a privilege missing on one of them fails it. A statement this function
// cannot read gives nothing, so an unknown spelling refuses rather than
// passes.
func MissingDrops(database string, lines []string) []string {
	granted := make(map[string]bool)
	revoked := make(map[string]bool)
	for _, line := range lines {
		statement, ok := parseStatement(line)
		if !ok || len(statement.on) == 0 {
			continue
		}
		db, table, ok := splitTarget(statement.on)
		if !ok {
			continue
		}
		for _, privilege := range Dropped {
			if !slices.ContainsFunc(statement.privileges, func(name string) bool { return covers(name, privilege) }) {
				continue
			}
			switch {
			case statement.revoke && matchesDatabase(db, database):
				revoked[privilege] = true
			case !statement.revoke && table == "*" && matchesDatabase(db, database):
				granted[privilege] = true
			}
		}
	}
	var missing []string
	for _, privilege := range Dropped {
		if !granted[privilege] || revoked[privilege] {
			missing = append(missing, privilege)
		}
	}
	return missing
}

// GrantedRoles returns, in order, the roles the role grants of lines, as SHOW
// GRANTS prints them, give their grantee: "GRANT r1, r2 TO u".
func GrantedRoles(lines []string) []string {
	var roles []string
	for _, line := range lines {
		statement, ok := parseStatement(line)
		if !ok || statement.revoke || len(statement.on) != 0 {
			continue
		}
		for _, role := range statement.privileges {
			if !slices.Contains(roles, role) {
				roles = append(roles, role)
			}
		}
	}
	return roles
}

// statement is one line SHOW GRANTS prints: the privileges or roles it
// names, unquoted, and for a privilege, the object it names them on, as
// words.
type statement struct {
	revoke     bool
	privileges []string
	on         []string
}

// parseStatement reads "GRANT <list> [ON <object>] TO <grantee> ..." or
// "REVOKE <list> ON <object> FROM <grantee>". It reports false for anything
// else.
func parseStatement(line string) (statement, bool) {
	words := splitWords(line)
	if len(words) < 3 {
		return statement{}, false
	}
	var parsed statement
	switch strings.ToUpper(words[0]) {
	case "GRANT":
	case "REVOKE":
		parsed.revoke = true
	default:
		return statement{}, false
	}
	end := slices.IndexFunc(words[1:], func(word string) bool {
		upper := strings.ToUpper(word)
		return upper == "ON" || upper == "TO" || upper == "FROM"
	})
	if end < 0 {
		return statement{}, false
	}
	end++
	parsed.privileges = splitList(strings.Join(words[1:end], " "))
	if strings.EqualFold(words[end], "ON") {
		rest := words[end+1:]
		last := slices.IndexFunc(rest, func(word string) bool {
			upper := strings.ToUpper(word)
			return upper == "TO" || upper == "FROM"
		})
		if last < 1 {
			return statement{}, false
		}
		parsed.on = rest[:last]
	}
	return parsed, true
}

// splitWords splits line at spaces outside backquotes and parentheses.
func splitWords(line string) []string {
	var words []string
	var word strings.Builder
	quoted, depth := false, 0
	for _, r := range line {
		switch {
		case r == '`':
			quoted = !quoted
		case quoted:
		case r == '(':
			depth++
		case r == ')':
			depth--
		case r == ' ' && depth == 0:
			if word.Len() > 0 {
				words = append(words, word.String())
				word.Reset()
			}
			continue
		}
		word.WriteRune(r)
	}
	if word.Len() > 0 {
		words = append(words, word.String())
	}
	return words
}

// splitList splits a privilege or role list at commas outside backquotes and
// parentheses, drops a privilege's column list, and unquotes a quoted name.
func splitList(list string) []string {
	var items []string
	var item strings.Builder
	quoted, depth := false, 0
	flush := func() {
		if name := strings.TrimSpace(item.String()); name != "" {
			items = append(items, unquote(name))
		}
		item.Reset()
	}
	for _, r := range list {
		switch {
		case r == '`':
			quoted = !quoted
		case quoted:
		case r == '(':
			depth++
			continue
		case r == ')':
			depth--
			continue
		case depth > 0:
			continue
		case r == ',':
			flush()
			continue
		}
		item.WriteRune(r)
	}
	flush()
	return items
}

// splitTarget splits the object a privilege is granted on, such as `*.*`,
// db.* or `my db`.t, into its database and table, unquoted. It reports false
// for an object it cannot read.
func splitTarget(words []string) (database, table string, ok bool) {
	if len(words) != 1 {
		return "", "", false
	}
	target := words[0]
	quoted := false
	for i, r := range target {
		switch {
		case r == '`':
			quoted = !quoted
		case !quoted && r == '.':
			return unquote(target[:i]), unquote(target[i+1:]), true
		}
	}
	return "", "", false
}

// unquote returns a backquoted name without its quotes and with a doubled
// backquote single, and any other name as it is.
func unquote(name string) string {
	if len(name) < 2 || name[0] != '`' || name[len(name)-1] != '`' {
		return name
	}
	return strings.ReplaceAll(name[1:len(name)-1], "``", "`")
}

// covers reports whether the privilege name, as SHOW GRANTS prints it,
// includes privilege: the privilege itself, DROP, which includes every DROP
// privilege, or ALL.
func covers(name, privilege string) bool {
	upper := strings.ToUpper(name)
	return upper == privilege || upper == "DROP" || upper == "ALL" || upper == "ALL PRIVILEGES"
}

// matchesDatabase reports whether db, the database of a grant, names
// database: `*`, the name itself, or a pattern ending with * whose prefix
// database begins with.
func matchesDatabase(db, database string) bool {
	if prefix, found := strings.CutSuffix(db, "*"); found {
		return strings.HasPrefix(database, prefix)
	}
	return db == database
}
