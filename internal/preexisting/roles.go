package preexisting

import (
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
)

// LeaveOutRoles removes from after, the read of a replayed history, each role
// that held, the read of the same database before the replay, holds too and
// that the history does not refer to, and returns the identities of the roles
// it removed, in the order after lists them. history is the text of the
// migrations the replay ran, and dialect gives the identities their
// identifier rules. The grants and memberships that name a removed role are
// removed with it.
//
// A role belongs to the server on every engine that reads one into a schema,
// so the reset before a replay leaves it in place: a MySQL, MariaDB or
// PostgreSQL server holds the roles of other databases and of earlier runs,
// and written from after, the checkpoint creates each of them wherever it is
// applied. A role that held does not hold, the replay created, and it stays.
//
// The catalog cannot say which of the held roles the history creates. A
// history that runs CREATE ROLE IF NOT EXISTS leaves the role on the server,
// so a second checkpoint on the same server finds it before the replay, with
// its memberships, and on MySQL and MariaDB with its grants too: the server
// keeps a table grant after DROP TABLE, so after the reset the held read lists
// the grant the replay then repeats. A rule read off the catalog leaves the
// history's role out of that second file. So a held role stays when the
// history's text names it, as a whole word in any letter case, inside a
// string or a comment included, since a name compared that loosely can only
// keep a role that should have gone. It also stays when something the replay
// created refers to it: a grant on a table or a view the held read does not
// hold, the owner of an object the held read records no owner for, and a
// row-level security policy, which belongs to a table the reset dropped. Each
// rule reads what is the same on every run of one history on one server, so
// two runs write the same file. A role the history creates under a name its
// text does not spell, such as one built by dynamic SQL, is still left out by
// a second run when nothing the replay created refers to it.
func LeaveOutRoles(dialect string, history []string, held, after *catalog.Database) []objectidentity.ID {
	if held == nil || after == nil || len(held.Roles) == 0 {
		return nil
	}
	before := make(map[string]bool, len(held.Roles))
	for _, role := range held.Roles {
		before[role.Name] = true
	}
	referenced := rolesTheReplayRefersTo(held, after)
	builder := objectidentity.NewBuilder(identifier.ForDialect(dialect))
	removed := make(map[string]bool)
	var leftOut []objectidentity.ID
	for _, role := range after.Roles {
		if before[role.Name] && !referenced[role.Name] && !mentioned(history, role.Name) {
			removed[role.Name] = true
			leftOut = append(leftOut, builder.Role(role.Name))
		}
	}
	if len(leftOut) == 0 {
		return nil
	}
	after.Roles = slices.DeleteFunc(slices.Clone(after.Roles), func(role catalog.Role) bool { return removed[role.Name] })
	after.Grants = slices.DeleteFunc(slices.Clone(after.Grants), func(grant catalog.Grant) bool { return removed[grant.Role] })
	after.RoleMemberships = slices.DeleteFunc(slices.Clone(after.RoleMemberships), func(membership catalog.RoleMembership) bool {
		return removed[membership.Role] || removed[membership.Member]
	})
	return leftOut
}

// ownedObject identifies an object an owner record is about.
type ownedObject struct{ kind, schema, name string }

// rolesTheReplayRefersTo returns the names of the roles that something the
// replay created refers to: a grant on a table or a view after holds and held
// does not, the owner of an object held records no owner for, and a row-level
// security policy.
func rolesTheReplayRefersTo(held, after *catalog.Database) map[string]bool {
	created := make(map[string]bool)
	for _, table := range after.Tables {
		created[table.Name] = true
	}
	for _, view := range after.Views {
		created[view.Name] = true
	}
	for _, table := range held.Tables {
		delete(created, table.Name)
	}
	for _, view := range held.Views {
		delete(created, view.Name)
	}
	owned := make(map[ownedObject]bool, len(held.ObjectOwners))
	for _, owner := range held.ObjectOwners {
		owned[ownedObject{owner.Kind, owner.Schema, owner.Name}] = true
	}
	named := make(map[string]bool)
	for _, grant := range after.Grants {
		if kind := strings.ToUpper(grant.ObjectType); (kind == "TABLE" || kind == "VIEW") && created[grant.ObjectName] {
			named[grant.Role] = true
		}
	}
	for _, owner := range after.ObjectOwners {
		if !owned[ownedObject{owner.Kind, owner.Schema, owner.Name}] {
			named[owner.Owner] = true
		}
	}
	for _, policy := range after.RLSPolicies {
		for role := range strings.SplitSeq(policy.ToRoles, ",") {
			named[strings.Trim(strings.TrimSpace(role), `"`)] = true
		}
	}
	return named
}

// mentioned reports whether a text of history holds name as a whole word, in
// any letter case: no letter, digit, underscore or dollar sign stands on
// either side of it.
func mentioned(history []string, name string) bool {
	if name == "" {
		return false
	}
	word := strings.ToLower(name)
	for _, text := range history {
		text = strings.ToLower(text)
		for offset := 0; ; {
			at := strings.Index(text[offset:], word)
			if at < 0 {
				break
			}
			start, end := offset+at, offset+at+len(word)
			if (start == 0 || !wordByte(text[start-1])) && (end == len(text) || !wordByte(text[end])) {
				return true
			}
			offset = start + 1
		}
	}
	return false
}

// wordByte reports whether b can continue an unquoted identifier.
func wordByte(b byte) bool {
	return b == '_' || b == '$' || b >= '0' && b <= '9' || b >= 'a' && b <= 'z' || b >= 0x80
}
