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

	"ptah.run/core/platform"
	"ptah.run/internal/sqlident"
)

// Cleanup lists, as CHECK GRANT spells them, the privileges that dropping
// every table, view and dictionary of a database needs: seeing the database
// and its tables, and dropping tables and dictionaries. Measured on 24.10 and
// 26.11, DROP VIEW of a plain view, of a materialized view with its own
// storage and of one with a TO target runs for a user that holds DROP TABLE
// or DROP VIEW there, and fails with code 497 only without both. The cleanup
// drops tables, which takes DROP TABLE, so DROP VIEW adds nothing, and asking
// for it refuses a user whose DROP VIEW alone is revoked although the
// cleanup would run.
const Cleanup = "SHOW DATABASES, SHOW TABLES, DROP TABLE, DROP DICTIONARY"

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
var Dropped = []string{"DROP TABLE", "DROP DICTIONARY"}

// MissingDrops returns, in the order of [Dropped], the privileges that no
// grantee holds on every object of database. Each element of grantees holds
// the statements SHOW GRANTS prints for one grantee: the session's user, or
// one of its enabled roles. The server gives a session what its user holds
// and what each enabled role holds, each grantee with its own grants and
// revokes, so a REVOKE of the user takes nothing from a role, and each grantee
// is read on its own. Two grantees that each hold a privilege on part of the
// database and together on all of it are not combined, so such a session is
// refused although the server lets it drop.
//
// A grantee holds a privilege when a GRANT names it, DROP or ALL on every
// table of a database part that names database: `*.*`, database.*, or a
// pattern whose unquoted trailing * makes it a prefix of database. A * inside
// backquotes is part of the name, as the server reads it: `dev*`.* names the
// database dev* alone. A REVOKE of the privilege, DROP or ALL on any object of
// a database part that names database takes it away from that grantee: the
// cleanup drops every object there, so a privilege missing on one of them
// fails it. A REVOKE GRANT OPTION FOR takes away only the right to grant.
//
// A statement this function cannot read fails closed: a GRANT it cannot read
// gives nothing, and a REVOKE it cannot read takes away each privilege it
// names, or every privilege of [Dropped] where it cannot read the names.
func MissingDrops(database string, grantees [][]string) []string {
	held := make(map[string]bool)
	for _, lines := range grantees {
		for _, privilege := range heldDrops(database, lines) {
			held[privilege] = true
		}
	}
	var missing []string
	for _, privilege := range Dropped {
		if !held[privilege] {
			missing = append(missing, privilege)
		}
	}
	return missing
}

// heldDrops returns, in the order of [Dropped], the privileges that lines, the
// statements SHOW GRANTS prints for one grantee, give on every object of
// database; see [MissingDrops].
func heldDrops(database string, lines []string) []string {
	granted := make(map[string]bool)
	revoked := make(map[string]bool)
	for _, line := range lines {
		statement, ok := parseStatement(line)
		if !ok {
			if isRevoke(line) {
				markAll(revoked, Dropped)
			}
			continue
		}
		if statement.grantOption || len(statement.on) == 0 {
			continue
		}
		db, table, readable := splitTarget(statement.on)
		switch {
		case statement.revoke && (!readable || db.matches(database)):
			markAll(revoked, statement.named())
		case !statement.revoke && readable && db.matches(database) && table.every():
			markAll(granted, statement.named())
		}
	}
	var held []string
	for _, privilege := range Dropped {
		if granted[privilege] && !revoked[privilege] {
			held = append(held, privilege)
		}
	}
	return held
}

// markAll sets each of privileges in marks.
func markAll(marks map[string]bool, privileges []string) {
	for _, privilege := range privileges {
		marks[privilege] = true
	}
}

// isRevoke reports whether line, a statement SHOW GRANTS printed, is a REVOKE.
func isRevoke(line string) bool {
	keyword, _, _ := strings.Cut(strings.TrimSpace(line), " ")
	return strings.EqualFold(keyword, "REVOKE")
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
// words. grantOption marks a REVOKE GRANT OPTION FOR, which leaves the
// privileges it names.
type statement struct {
	revoke      bool
	grantOption bool
	privileges  []string
	on          []string
}

// named returns, in the order of [Dropped], the privileges of [Dropped] the
// statement names, itself or through DROP or ALL.
func (s statement) named() []string {
	var named []string
	for _, privilege := range Dropped {
		if slices.ContainsFunc(s.privileges, func(name string) bool { return covers(name, privilege) }) {
			named = append(named, privilege)
		}
	}
	return named
}

// parseStatement reads "GRANT <list> [ON <object>] TO <grantee> ...",
// "REVOKE <list> ON <object> FROM <grantee>" and "REVOKE GRANT OPTION FOR
// <list> ON <object> FROM <grantee>", as 24.10 and 26.11 print them. It
// reports false for anything else.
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
	first := 1
	if parsed.revoke && len(words) > 4 && strings.EqualFold(strings.Join(words[1:4], " "), "GRANT OPTION FOR") {
		parsed.grantOption = true
		first = 4
	}
	end := slices.IndexFunc(words[first:], func(word string) bool {
		upper := strings.ToUpper(word)
		return upper == "ON" || upper == "TO" || upper == "FROM"
	})
	if end < 1 {
		return statement{}, false
	}
	end += first
	parsed.privileges = splitList(strings.Join(words[first:end], " "))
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

// quoteState follows the backquoted names of a statement as the server
// prints it. A backquote opens and closes a name, and inside one a backslash
// escapes the character after it: measured on 24.10 and 26.11, the server
// prints the name rn3\x as `rn3\\x` and a`b as `a\`b`, and never doubles a
// backquote.
type quoteState struct{ quoted, escaped bool }

// literal reports whether r belongs to a backquoted name, its backquotes
// included, and moves the state past r.
func (s *quoteState) literal(r rune) bool {
	switch {
	case s.escaped:
		s.escaped = false
		return true
	case s.quoted && r == '\\':
		s.escaped = true
		return true
	case r == '`':
		s.quoted = !s.quoted
		return true
	}
	return s.quoted
}

// splitWords splits line at spaces outside backquotes and parentheses.
func splitWords(line string) []string {
	var words []string
	var word strings.Builder
	var quote quoteState
	depth := 0
	for _, r := range line {
		switch {
		case quote.literal(r):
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
// parentheses, drops a privilege's column list, and reads a quoted name
// ([readName]).
func splitList(list string) []string {
	var items []string
	var item strings.Builder
	var quote quoteState
	depth := 0
	flush := func() {
		if name := strings.TrimSpace(item.String()); name != "" {
			items = append(items, readName(name))
		}
		item.Reset()
	}
	for _, r := range list {
		switch {
		case quote.literal(r):
			if depth > 0 {
				continue
			}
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

// splitTarget splits the object a privilege is granted on, such as *.*,
// db.*, `my db`.t or `dev-`*.*, at the dot outside backquotes, and reads each
// side ([readPart]). It reports false for an object it cannot read.
func splitTarget(words []string) (database, table objectPart, ok bool) {
	if len(words) != 1 {
		return objectPart{}, objectPart{}, false
	}
	target := words[0]
	var quote quoteState
	for i, r := range target {
		switch {
		case quote.literal(r):
		case r == '.':
			database, databaseOK := readPart(target[:i])
			table, tableOK := readPart(target[i+1:])
			return database, table, databaseOK && tableOK
		}
	}
	return objectPart{}, objectPart{}, false
}

// objectPart is one side of the object a privilege is granted on, a database
// or a table: its name, unquoted, and whether an unquoted trailing * makes the
// name a prefix that every name beginning with it matches. A bare * is the
// empty prefix, which every name matches.
type objectPart struct {
	name    string
	pattern bool
}

// matches reports whether the part names name.
func (p objectPart) matches(name string) bool {
	if p.pattern {
		return strings.HasPrefix(name, p.name)
	}
	return p.name == name
}

// every reports whether the part, as the table side of an object, names every
// table of the database: the * of db.*.
func (p objectPart) every() bool {
	return p.pattern && p.name == ""
}

// readPart reads one side of an object as SHOW GRANTS prints it: a bare name
// or a backquoted one, optionally followed by an unquoted * that makes it a
// pattern. Measured on 24.10 and 26.11, the server prints `dev*`.* for the
// database named dev*, whose * is part of the name, and `dev-`*.* for the
// databases beginning with dev-. It reports false for any other spelling,
// such as a * inside a bare name or a name only partly backquoted.
func readPart(part string) (objectPart, bool) {
	name, pattern := strings.CutSuffix(part, "*")
	if strings.HasPrefix(name, "`") {
		read, ok := sqlident.ReadName(platform.ClickHouse, name)
		return objectPart{name: read, pattern: pattern}, ok
	}
	if strings.ContainsAny(name, "`*") {
		return objectPart{}, false
	}
	return objectPart{name: name, pattern: pattern}, true
}

// readName returns a backquoted name as the server reads it, with its
// backslash escapes decoded ([sqlident.ReadName]), and any other name, or a
// quoted one that does not read back, as it is.
func readName(name string) string {
	if strings.HasPrefix(name, "`") {
		if read, ok := sqlident.ReadName(platform.ClickHouse, name); ok {
			return read
		}
	}
	return name
}

// covers reports whether the privilege name, as SHOW GRANTS prints it,
// includes privilege: the privilege itself, DROP, which includes every DROP
// privilege, or ALL.
func covers(name, privilege string) bool {
	upper := strings.ToUpper(name)
	return upper == privilege || upper == "DROP" || upper == "ALL" || upper == "ALL PRIVILEGES"
}
