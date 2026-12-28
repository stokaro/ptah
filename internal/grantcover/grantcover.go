// Package grantcover finds the grants wider than one table or one routine
// that keep a privilege a declared REVOKE on it names: the ones the database
// holds, and the grants on its database the schema declares and the plan
// adds. It serves targets where a REVOKE on a table takes only a grant on
// that table ([platform.TableRevokeTakesOnlyTableGrants]): there such a
// revoke cannot take the privilege, and the server refuses it when the role
// holds nothing on the table itself. A REVOKE on a function or a procedure
// takes only a grant on that routine where
// [platform.RoutineRevokeTakesOnlyRoutineGrants] says so: measured on MySQL
// 8.4.13 and MariaDB 11.8.9, with the role holding EXECUTE on the routine's
// database and nothing on the routine, REVOKE EXECUTE ON FUNCTION fails with
// Error 1403.
//
// The grant comparison asks [Find] and [FindOnRoutine] before it leaves out
// a revoke on a table or a routine the plan creates, and the comparison's
// callers refuse, through [Validate], a declaration that revokes a privilege
// a wider grant keeps. Both read one predicate, so the revoke the comparison
// leaves out is never one the refusal would have named.
package grantcover

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/membershipplan"
	"ptah.run/internal/mysqlgrants"
)

// publicGrantee is the grantee whose privileges every role holds.
const publicGrantee = "PUBLIC"

// Target is what [Find] reads of the target beyond the two schemas.
type Target struct {
	// AllPrivileges is what ALL grants on each object kind of the target.
	// ALL in a revoke names what it grants on a table, so a grant on the
	// database of a privilege no table carries, such as EXECUTE, keeps
	// nothing a REVOKE ALL on a table names. A declared grant on the database
	// counts for a privilege only where ALL on a schema of the target grants
	// it: on MySQL and MariaDB a grant on a database reaches its tables, and
	// on Oracle, which lists nothing for a schema, a declared grant on one is
	// no grant on its tables. The zero value lists nothing: ALL then names
	// every privilege, and a declared grant counts for every privilege it
	// names.
	AllPrivileges descriptor.AllPrivileges
	// Semantics gives the name the target stores for a table, a database or
	// a role a declaration names, which is the name a read reports: on Oracle
	// the revoke's table t48 is the table T48 a read lists. The zero value
	// takes each name as written.
	Semantics identifier.Semantics
	// Memberships is what the plan does with role memberships, which decides
	// the holders ([ptah.run/internal/membershipplan.Read]). The zero value
	// plans none, and every membership current holds counts.
	Memberships membershipplan.Declared
}

// Cover is a grant wider than one table or one routine that gives a role a
// privilege a REVOKE on it names, or a grant on the object itself that
// another grantee holds.
type Cover struct {
	// Grantee holds the grant: the revoke's role, PUBLIC, or a role either
	// holds through memberships.
	Grantee string
	// Grant is what the grantee holds, in the words a REVOKE of it uses:
	// "SELECT ON d2.*", "SELECT ON *.*", "SELECT ANY TABLE", "SELECT ANY
	// TABLE ON SCHEMA APP" or "EXECUTE ON FUNCTION f". A declared grant is spelled with its own
	// privileges, those the revoke names and the database does not hold yet:
	// "ALL ON d2.*" or "SELECT, INSERT ON d2.*".
	Grant string
	// Declared is true for a grant on the table's database that the schema
	// declares and the database does not hold yet. The plan grants it, so it
	// keeps the privilege as a held one does.
	Declared bool
	// AlsoDeclared is true for a held grant on the table's database that the
	// schema declares too. A revoke of it is no way out, since the plan would
	// grant it again.
	AlsoDeclared bool
	// OnTable is true for a grant on the table or the routine itself, held
	// by PUBLIC or by a role the revoke's role holds, rather than a grant
	// wider than the object.
	OnTable bool
}

// Find returns the grants wider than table that give role a privilege
// privileges names: a grant on the table's database, a grant on every table,
// and a grant on every table of the table's schema, that current holds for a
// holder of role's privileges, and then a grant on the table's database that
// desired declares for a holder and current does not hold yet, which the plan
// adds before the revoke would run. The holders are role, PUBLIC and every
// role either holds through memberships, as [holders] says. A grant on the
// table itself keeps the privilege too where a holder other than role holds
// it, or desired declares it for one, since the revoke takes only role's. A
// grant on the database that the plan removes is left out, because it keeps
// nothing once the plan runs: one desired revokes there, and one held by a
// role desired declares and does not grant there. target says what ALL
// grants, how the target stores a declared name, and what the plan does with
// memberships.
//
// A table named without its database is in the database the read describes,
// [catalog.Database.CurrentDatabase] where the read names it, and a grant on
// another database is no cover for it. That database is compared without
// regard to case, as a server that folds names compares it, and so is a table
// that names it in any case. A read that does
// not name its database reports grants on it alone, so a grant on any
// database counts for the table there: a declared grant whose database cannot
// be compared only refuses more.
//
// known is false when current does not say which grants on every table
// exist, or says only some of them, as a read made without the privilege to
// look does not. The covers are then the grants the read established, and a
// caller cannot tell that nothing else covers the table.
func Find(
	desired *schemamodel.Database, current *catalog.Database, role string, privileges []string, table string, target Target,
) (covers []Cover, known bool) {
	return find(desired, current, role, privileges, revokedObject{kind: tableKind, name: table}, target)
}

// FindOnRoutine is [Find] for a revoke on the routine of kind, FUNCTION or
// PROCEDURE: the grants wider than the routine that give role a privilege
// privileges names, and a grant on the routine itself that a holder other
// than role holds, or desired declares for one. ALL in privileges names what
// ALL grants on a routine of that kind. The routine's name compares without
// regard to case, as the MySQL family compares a routine's name, and a grant
// on ROUTINE names a routine of either kind. known is also false where the
// read established the grants on every table and not those on every routine
// ([catalog.Database.RoutineWideGrantsUnread]).
func FindOnRoutine(
	desired *schemamodel.Database, current *catalog.Database, role string, privileges []string, kind, routine string, target Target,
) (covers []Cover, known bool) {
	return find(desired, current, role, privileges, revokedObject{kind: strings.ToUpper(strings.TrimSpace(kind)), name: routine}, target)
}

// find is [Find] and [FindOnRoutine] for the object a revoke names.
func find(
	desired *schemamodel.Database, current *catalog.Database, role string, privileges []string, object revokedObject, target Target,
) (covers []Cover, known bool) {
	if current == nil {
		return nil, false
	}
	all := target.AllPrivileges
	spelled := object.name
	desired, current = onSessionDatabase(desired, current)
	desired, role = storedNames(desired, target.Semantics), target.Semantics.StoredName(role)
	table := storedTable(object.name, target.Semantics)
	privileges = onTable(privileges, all.All(object.kind))
	holding := holders(current, role, target.Memberships)
	held := func(grantee string) bool {
		_, holds := holding[grantee]
		return holds || everyAccount(current, grantee)
	}
	scope := scopeOf(current, table)
	for _, grant := range current.Grants {
		if !isSchema(grant.ObjectType) || !scope.reaches(grant.ObjectName) || !held(grant.Role) || !names(privileges, grant.Privilege) || removed(desired, grant) {
			continue
		}
		covers = append(covers, Cover{
			Grantee: grant.Role, Grant: grant.Privilege + " ON " + coveringDatabase(current, grant) + ".*", AlsoDeclared: declares(desired, grant),
		})
	}
	for _, grant := range current.WideGrants {
		elsewhere := grant.Schema != "" && scope.qualified && !strings.EqualFold(grant.Schema, scope.database)
		if !elsewhere && held(grant.Role) && names(privileges, grant.Privilege) {
			covers = append(covers, Cover{Grantee: grant.Role, Grant: grant.Grant})
		}
	}
	covers = append(covers, declaredCovers(desired, current, privileges, all, scope, held)...)
	others := func(grantee string) bool { return !sameGrantee(grantee, role) && held(grantee) }
	if object.kind == tableKind {
		covers = append(covers, tableCovers(desired, current, privileges, table, spelled, scope, others)...)
	} else {
		covers = append(covers, routineCovers(desired, current, privileges, object.kind, table, spelled, scope, others)...)
	}
	known = current.WideGrants != nil && !current.WideGrantsPartial
	return covers, known && (object.kind == tableKind || !current.RoutineWideGrantsUnread)
}

// tableKind is the object kind of a revoke on a table or a view.
const tableKind = "TABLE"

// revokedObject is the table or the routine a declared revoke names.
type revokedObject struct {
	// kind is TABLE, FUNCTION or PROCEDURE.
	kind string
	// name is the object as the revoke names it, with or without its
	// database.
	name string
}

// revokedObjectOf is the table or the routine revoke names, and false for a
// revoke on any other kind of object.
func revokedObjectOf(revoke schemamodel.Grant) (revokedObject, bool) {
	switch {
	case revoke.OnTable != "":
		return revokedObject{kind: tableKind, name: revoke.OnTable}, true
	case revoke.OnRoutine != "":
		kind := strings.ToUpper(strings.TrimSpace(revoke.RoutineKind))
		if kind == "" {
			kind = "FUNCTION"
		}
		return revokedObject{kind: kind, name: revoke.OnRoutine}, true
	default:
		return revokedObject{}, false
	}
}

// takesOnlyItsOwnGrants reports whether a REVOKE on the object takes only a
// grant on it on dialect: [platform.TableRevokeTakesOnlyTableGrants] for a
// table, [platform.RoutineRevokeTakesOnlyRoutineGrants] for a routine.
func (o revokedObject) takesOnlyItsOwnGrants(dialect string) bool {
	if o.kind == tableKind {
		return platform.TableRevokeTakesOnlyTableGrants(dialect)
	}
	return platform.RoutineRevokeTakesOnlyRoutineGrants(dialect)
}

// noun is the word a refusal uses for the object's kind: "table",
// "function" or "procedure".
func (o revokedObject) noun() string {
	return strings.ToLower(o.kind)
}

// String is the object as a refusal names it: "table t1" or "function f".
func (o revokedObject) String() string {
	return o.noun() + " " + o.name
}

// routineCovers is [tableCovers] for the routine name of kind: the grants on
// it that current holds or desired declares for a grantee others names, each
// privilege privileges names a cover of its own, spelled with the routine as
// the revoke spells it. A grant the plan removes keeps nothing, as
// [removedFromRoutine] says.
func routineCovers(
	desired *schemamodel.Database, current *catalog.Database, privileges []string, kind, routine, spelled string,
	scope tableScope, others func(grantee string) bool,
) []Cover {
	_, name := tableName(routine)
	there := kind + " " + spelled
	var covers []Cover
	for _, grant := range current.Grants {
		if !routineKindsMeet(grant.ObjectType, kind) || !strings.EqualFold(grant.ObjectName, name) || !scope.reaches(grant.Schema) ||
			!others(grant.Role) || !names(privileges, grant.Privilege) || removedFromRoutine(desired, grant, kind, name) {
			continue
		}
		covers = append(covers, Cover{
			Grantee: grant.Role, Grant: grant.Privilege + " ON " + there, OnTable: true,
			AlsoDeclared: declaresOnRoutine(desired, grant.Role, kind, name, grant.Privilege),
		})
	}
	if desired == nil {
		return covers
	}
	for _, declared := range desired.Grants {
		if !onRoutine(declared, kind, name) || !others(declared.Role) {
			continue
		}
		for _, privilege := range declared.Privileges {
			privilege = strings.ToUpper(strings.TrimSpace(privilege))
			if isAll(privilege) || !names(privileges, privilege) || holdsOnRoutine(current, declared.Role, kind, name, privilege, scope) {
				continue
			}
			covers = append(covers, Cover{Grantee: declared.Role, Grant: privilege + " ON " + there, OnTable: true, Declared: true})
		}
	}
	return covers
}

// routineKindsMeet reports whether a grant on a routine of kind a can name
// the routine of kind b: the kinds are one, or either is ROUTINE, which names
// a routine of either kind. FUNCTION and PROCEDURE name two routines.
func routineKindsMeet(a, b string) bool {
	a, b = strings.ToUpper(strings.TrimSpace(a)), strings.ToUpper(strings.TrimSpace(b))
	return a == b || a == "ROUTINE" || b == "ROUTINE"
}

// onRoutine reports whether declared is a grant or a revoke on the routine
// name of kind, named with or without its database.
func onRoutine(declared schemamodel.Grant, kind, name string) bool {
	if declared.OnRoutine == "" {
		return false
	}
	_, declaredName := tableName(declared.OnRoutine)
	declaredKind := declared.RoutineKind
	if strings.TrimSpace(declaredKind) == "" {
		declaredKind = "FUNCTION"
	}
	return strings.EqualFold(declaredName, name) && routineKindsMeet(declaredKind, kind)
}

// holdsOnRoutine reports whether current holds privilege on the routine name
// of kind for grantee.
func holdsOnRoutine(current *catalog.Database, grantee, kind, name, privilege string, scope tableScope) bool {
	return slices.ContainsFunc(current.Grants, func(grant catalog.Grant) bool {
		return routineKindsMeet(grant.ObjectType, kind) && strings.EqualFold(grant.ObjectName, name) && scope.reaches(grant.Schema) &&
			sameGrantee(grant.Role, grantee) && strings.EqualFold(strings.TrimSpace(grant.Privilege), privilege)
	})
}

// declaresOnRoutine reports whether desired grants privilege, or ALL, on the
// routine name of kind to grantee.
func declaresOnRoutine(desired *schemamodel.Database, grantee, kind, name, privilege string) bool {
	return desired != nil && slices.ContainsFunc(desired.Grants, func(declared schemamodel.Grant) bool {
		return sameGrantee(declared.Role, grantee) && onRoutine(declared, kind, name) && names(declared.Privileges, privilege)
	})
}

// removedFromRoutine is [removedFromTable] for a held grant on the routine
// name of kind.
func removedFromRoutine(desired *schemamodel.Database, grant catalog.Grant, kind, name string) bool {
	if desired == nil {
		return false
	}
	there := func(declared schemamodel.Grant) bool {
		return declared.Role == grant.Role && onRoutine(declared, kind, name) && names(declared.Privileges, grant.Privilege)
	}
	if slices.ContainsFunc(desired.RevokedGrants, there) {
		return true
	}
	declared := slices.ContainsFunc(desired.Roles, func(role schemamodel.Role) bool { return role.Name == grant.Role })
	return declared && !slices.ContainsFunc(desired.Grants, there)
}

// storedNames is desired with the roles, tables and databases its roles,
// grants and revokes name spelled as semantics says the target stores them,
// so each compares with a read name as it is. desired is not changed.
func storedNames(desired *schemamodel.Database, semantics identifier.Semantics) *schemamodel.Database {
	if desired == nil {
		return nil
	}
	stored := &schemamodel.Database{
		Roles:         slices.Clone(desired.Roles),
		Grants:        slices.Clone(desired.Grants),
		RevokedGrants: slices.Clone(desired.RevokedGrants),
	}
	for i := range stored.Roles {
		stored.Roles[i].Name = semantics.StoredName(stored.Roles[i].Name)
	}
	for _, grants := range [][]schemamodel.Grant{stored.Grants, stored.RevokedGrants} {
		for i := range grants {
			grants[i].Role = semantics.StoredName(grants[i].Role)
			grants[i].OnSchema = semantics.StoredName(grants[i].OnSchema)
			grants[i].OnTable = storedTable(grants[i].OnTable, semantics)
		}
	}
	return stored
}

// onSessionDatabase returns desired and current with each grant on the
// database itself named as a grant on the database current describes
// ([catalog.Database.CurrentDatabase]). The MySQL family grants on the
// database the session selected with `GRANT ... ON *`, which is the grant
// `GRANT ... ON db.*` makes, and it keeps the privilege on every table there
// as that one does. A read that names no database is returned with desired as
// they are. Neither argument is changed.
func onSessionDatabase(desired *schemamodel.Database, current *catalog.Database) (*schemamodel.Database, *catalog.Database) {
	name := current.CurrentDatabase
	if name == "" {
		return desired, current
	}
	if slices.ContainsFunc(current.Grants, func(grant catalog.Grant) bool { return isDatabase(grant.ObjectType) }) {
		named := *current
		named.Grants = slices.Clone(current.Grants)
		for i, grant := range named.Grants {
			if isDatabase(grant.ObjectType) {
				named.Grants[i].ObjectType, named.Grants[i].ObjectName = "SCHEMA", name
			}
		}
		current = &named
	}
	onDatabase := func(grant schemamodel.Grant) bool { return grant.OnDatabase }
	if desired == nil ||
		(!slices.ContainsFunc(desired.Grants, onDatabase) && !slices.ContainsFunc(desired.RevokedGrants, onDatabase)) {
		return desired, current
	}
	named := *desired
	named.Grants, named.RevokedGrants = slices.Clone(desired.Grants), slices.Clone(desired.RevokedGrants)
	for _, grants := range [][]schemamodel.Grant{named.Grants, named.RevokedGrants} {
		for i := range grants {
			if grants[i].OnDatabase {
				grants[i].OnDatabase, grants[i].OnSchema = false, name
			}
		}
	}
	return &named, current
}

// isDatabase reports whether a grant's object type is the database itself.
func isDatabase(objectType string) bool {
	return strings.EqualFold(strings.TrimSpace(objectType), "DATABASE")
}

// storedTable is table, named as table or database.table, with each part
// spelled as semantics says the target stores it.
func storedTable(table string, semantics identifier.Semantics) string {
	database, name, qualified := strings.Cut(table, ".")
	if !qualified {
		return semantics.StoredName(table)
	}
	return semantics.StoredName(database) + "." + semantics.StoredName(name)
}

// tableCovers is the grants on table that current holds or desired declares
// for a grantee others names, each privilege privileges names a cover of its
// own, spelled with the table as the revoke spells it. A grant on some
// columns of the table keeps only those columns, and a grant the plan removes
// keeps nothing, as [removedFromTable] says.
func tableCovers(
	desired *schemamodel.Database, current *catalog.Database, privileges []string, table, spelled string,
	scope tableScope, others func(grantee string) bool,
) []Cover {
	_, name := tableName(table)
	var covers []Cover
	for _, grant := range current.Grants {
		if !isTable(grant.ObjectType) || grant.Column != "" || grant.ObjectName != name || !scope.reaches(grant.Schema) ||
			!others(grant.Role) || !names(privileges, grant.Privilege) || removedFromTable(desired, grant, table) {
			continue
		}
		covers = append(covers, Cover{
			Grantee: grant.Role, Grant: grant.Privilege + " ON " + spelled, OnTable: true,
			AlsoDeclared: declaresOnTable(desired, grant.Role, table, grant.Privilege),
		})
	}
	if desired == nil {
		return covers
	}
	for _, declared := range desired.Grants {
		if declared.OnTable != table || len(declared.Columns) > 0 || !others(declared.Role) {
			continue
		}
		for _, privilege := range declared.Privileges {
			privilege = strings.ToUpper(strings.TrimSpace(privilege))
			if isAll(privilege) || !names(privileges, privilege) || holdsOnTable(current, declared.Role, name, privilege, scope) {
				continue
			}
			covers = append(covers, Cover{Grantee: declared.Role, Grant: privilege + " ON " + spelled, OnTable: true, Declared: true})
		}
	}
	return covers
}

// tableName splits a revoke's table into its database, empty where it names
// none, and its name.
func tableName(table string) (database, name string) {
	database, name, qualified := strings.Cut(table, ".")
	if !qualified {
		return "", table
	}
	return database, name
}

// isTable reports whether a grant's object type is a table or a view.
func isTable(objectType string) bool {
	return strings.EqualFold(strings.TrimSpace(objectType), "TABLE")
}

// holdsOnTable reports whether current holds privilege on the table name for
// grantee, on the whole table.
func holdsOnTable(current *catalog.Database, grantee, name, privilege string, scope tableScope) bool {
	return slices.ContainsFunc(current.Grants, func(grant catalog.Grant) bool {
		return isTable(grant.ObjectType) && grant.Column == "" && grant.ObjectName == name && scope.reaches(grant.Schema) &&
			sameGrantee(grant.Role, grantee) && strings.EqualFold(strings.TrimSpace(grant.Privilege), privilege)
	})
}

// declaresOnTable reports whether desired grants privilege, or ALL, on table
// to grantee.
func declaresOnTable(desired *schemamodel.Database, grantee, table, privilege string) bool {
	return desired != nil && slices.ContainsFunc(desired.Grants, func(declared schemamodel.Grant) bool {
		return sameGrantee(declared.Role, grantee) && declared.OnTable == table && len(declared.Columns) == 0 &&
			names(declared.Privileges, privilege)
	})
}

// removedFromTable reports whether the plan removes a held grant on table, as
// [removed] reports it for a grant on a database: desired revokes the
// privilege on the table from the grant's grantee, or the grantee is a role
// desired declares and desired does not grant the privilege there.
func removedFromTable(desired *schemamodel.Database, grant catalog.Grant, table string) bool {
	if desired == nil {
		return false
	}
	there := func(declared schemamodel.Grant) bool {
		return declared.Role == grant.Role && declared.OnTable == table && len(declared.Columns) == 0 &&
			names(declared.Privileges, grant.Privilege)
	}
	if slices.ContainsFunc(desired.RevokedGrants, there) {
		return true
	}
	declared := slices.ContainsFunc(desired.Roles, func(role schemamodel.Role) bool { return role.Name == grant.Role })
	return declared && !slices.ContainsFunc(desired.Grants, there)
}

// holders is role, PUBLIC, and every role either of them holds through a
// chain of memberships: those current holds and the plan keeps, and those
// desired declares, which the plan grants, as memberships says. A member
// holds what its roles hold, so a REVOKE on a table takes nothing a role's
// wider grant gives it: measured on MySQL 8.4.13, after GRANT parent TO member
// with parent holding SELECT ON `gc%`.*, REVOKE SELECT ON gcdb.t1 FROM member
// succeeds and a session of member with member active reads t1.
//
// A membership the plan removes passes nothing on once the plan runs, and is
// left out: measured on MySQL 26.10.0, a plan that revokes SELECT on t1 from
// member and removes member's membership in parent, which holds SELECT on the
// database, leaves a session of member refused t1 with Error 1142. The plan
// revokes the privilege before it removes the membership, and nothing reads
// the table between the two statements. Where PUBLIC is a role of that name
// ([catalog.Database.PublicIsRole]), it is no holder of its own.
//
// Every account holds the roles [catalog.EveryAccountUnread.Roles] names, the
// MySQL mandatory roles a read found beside a role named PUBLIC, so each is a
// holder too, and so is what it holds. Measured on MySQL 26.10.0 with the
// mandatory role mand holding SELECT on the database of t1 and the role
// PUBLIC beside it: after REVOKE SELECT ON t1 FROM r, a login holding r reads
// t1 once SET ROLE ALL makes mand active.
func holders(current *catalog.Database, role string, memberships membershipplan.Declared) map[string]holder {
	held := make(map[string][]string)
	for _, membership := range current.RoleMemberships {
		if memberships.Fate(current, membership) != membershipplan.Removed {
			held[membership.Member] = append(held[membership.Member], membership.Role)
		}
	}
	for key := range memberships.Stated() {
		held[key.Member] = append(held[key.Member], key.Role)
	}
	seen := map[string]holder{role: {}}
	queue := []string{role}
	everyone := func(name string) {
		if _, reached := seen[name]; !reached {
			seen[name] = holder{everyAccount: true}
			queue = append(queue, name)
		}
	}
	if !current.PublicIsRole {
		everyone(publicGrantee)
	}
	if unread := current.EveryAccountHoldsUnread; unread != nil {
		for _, name := range unread.Roles {
			everyone(name)
		}
	}
	for len(queue) > 0 {
		member := queue[0]
		queue = queue[1:]
		for _, granted := range held[member] {
			if _, reached := seen[granted]; !reached {
				seen[granted] = holder{through: member, everyAccount: seen[member].everyAccount}
				queue = append(queue, granted)
			}
		}
	}
	return seen
}

// holder is how a holder of a revoke's role holds its privileges
// ([holders]).
type holder struct {
	// through is the holder that holds this one directly, and empty for the
	// revoke's role and for a holder every account holds through no
	// membership: PUBLIC, and a role [catalog.EveryAccountUnread.Roles] names.
	through string
	// everyAccount is true where every account holds it, through no
	// membership or through a chain of them from such a holder.
	everyAccount bool
}

// everyAccount reports whether grantee is PUBLIC, every account's grantee,
// in any case, as MariaDB reports it in upper case whatever the GRANT wrote.
// Where PUBLIC is a role of that name ([catalog.Database.PublicIsRole]), no
// grantee is.
func everyAccount(current *catalog.Database, grantee string) bool {
	return !current.PublicIsRole && strings.EqualFold(grantee, publicGrantee)
}

// tableScope is the database a revoke's table is in, as far as the read says.
type tableScope struct {
	database string
	// qualified is true where the database is known: the table names it, or
	// the read names the database it describes.
	qualified bool
	// session is true where the database is the one the read describes: a
	// table named without its database, or one that names that database in
	// any case.
	session bool
}

// scopeOf is the database of table, named as database.table or, without its
// database, in the database current describes.
func scopeOf(current *catalog.Database, table string) tableScope {
	database, _, qualified := strings.Cut(table, ".")
	if !qualified {
		database = current.CurrentDatabase
	}
	session := current.CurrentDatabase != "" && strings.EqualFold(database, current.CurrentDatabase)
	return tableScope{database: database, qualified: database != "", session: session}
}

// reaches reports whether a grant on database name gives a privilege on the
// table. Where the database is unknown, a grant on any database does. The
// database the read describes is compared without regard to case: a server
// that folds names, with lower_case_table_names 1 or 2, holds one database
// under both spellings, and on one that does not, a grant on a database that
// differs only in case only refuses more.
func (s tableScope) reaches(name string) bool {
	return !s.qualified || name == s.database || (s.session && strings.EqualFold(name, s.database))
}

// declaredCovers is the grants on the table's database that desired declares
// for a grantee held names, spelled with the privileges the plan adds.
func declaredCovers(
	desired *schemamodel.Database, current *catalog.Database, privileges []string, all descriptor.AllPrivileges,
	scope tableScope, held func(grantee string) bool,
) []Cover {
	if desired == nil {
		return nil
	}
	var covers []Cover
	for _, declared := range desired.Grants {
		grantee := declared.Role
		if declared.OnSchema == "" || !scope.reaches(declared.OnSchema) || !held(grantee) {
			continue
		}
		if granted := planned(declared, current, privileges, all); granted != "" {
			covers = append(covers, Cover{Grantee: grantee, Grant: granted + " ON " + declared.OnSchema + ".*", Declared: true})
		}
	}
	return covers
}

// isSchema reports whether a grant's object type is a whole database.
func isSchema(objectType string) bool {
	return strings.EqualFold(strings.TrimSpace(objectType), "SCHEMA")
}

// planned returns what the declared grant on a database adds of privileges:
// ALL when it names ALL, or else each privilege it names that privileges
// names too, in its order. A privilege ALL on a schema of the target does not
// grant adds nothing to the database's tables, nor does one current holds
// there already.
func planned(declared schemamodel.Grant, current *catalog.Database, privileges []string, all descriptor.AllPrivileges) string {
	grantee := declared.Role
	onSchema := all.All("SCHEMA")
	adds := func(privilege string) bool {
		reaches := len(all.Kinds) == 0 || slices.ContainsFunc(onSchema, func(name string) bool { return strings.EqualFold(name, privilege) })
		return reaches && names(privileges, privilege) && !slices.ContainsFunc(current.Grants, func(grant catalog.Grant) bool {
			return strings.EqualFold(strings.TrimSpace(grant.ObjectType), "SCHEMA") && sameGrantee(grant.Role, grantee) &&
				grant.ObjectName == declared.OnSchema && strings.EqualFold(strings.TrimSpace(grant.Privilege), privilege)
		})
	}
	var added []string
	for _, privilege := range declared.Privileges {
		privilege = strings.ToUpper(strings.TrimSpace(privilege))
		if isAll(privilege) {
			if slices.ContainsFunc(privileges, adds) {
				return "ALL"
			}
			continue
		}
		if adds(privilege) {
			added = append(added, privilege)
		}
	}
	return strings.Join(added, ", ")
}

// Validate refuses each declared revoke on a table that a grant wider than it
// keeps, on a target where a REVOKE on a table takes only a grant on that
// table, and each declared revoke on a routine that a grant wider than it
// keeps, on a target where a REVOKE on a routine takes only a grant on that
// routine ([platform.RoutineRevokeTakesOnlyRoutineGrants]). It returns nil
// for every other revoke. The revoke is refused whether the plan creates the
// object or it exists: on an existing one the plan finds nothing under its
// name to revoke and reads as synced, and the role or a member of it keeps
// the privilege. Measured on MySQL 8.4.13: with `GRANT EXECUTE ON * TO r`
// and `REVOKE EXECUTE ON FUNCTION f FROM r` declared, a plan without the
// refusal grants EXECUTE on the database, reads as synced after the apply,
// and r executes f.
//
// A revoke is refused too where the revoke's principal, or a holder of it
// through the memberships the plan keeps, is a principal whose privileges the
// read did not read in full ([catalog.Database.UnreadRoles]), or where every
// account holds roles the read cannot name
// ([catalog.Database.EveryAccountHoldsUnread] with no
// [catalog.EveryAccountUnread.Roles]): no cover can be ruled out then, and a
// revoke planned in silence can leave a member reading the table. Where the
// read names those roles, each is a holder ([holders]) and refuses the revoke
// only through a grant that covers the table or a principal it holds.
// Measured on MySQL 26.10.0: with the role 'nm@localhost'@'%' holding SELECT
// on t1 beside the login 'nm'@'localhost', the role nmh holding it and
// SELECT on t1, and the login nmu holding nmh, REVOKE SELECT ON t1 FROM nmh
// succeeds and nmu still reads t1.
//
// target is what [Find] reads, for dialect.
func Validate(dialect string, desired *schemamodel.Database, current *catalog.Database, target Target) error {
	if desired == nil || current == nil {
		return nil
	}
	var problems []error
	for _, revoke := range desired.RevokedGrants {
		object, named := revokedObjectOf(revoke)
		if !named || !object.takesOnlyItsOwnGrants(dialect) {
			continue
		}
		role := target.Semantics.StoredName(revoke.Role)
		holding := holders(current, role, target.Memberships)
		kind := principalKind(desired, current, role)
		problems = append(problems, unreadHolderErrs(current, revoke, object, kind, role, holding)...)
		covers, _ := find(desired, current, revoke.Role, revoke.Privileges, object, target)
		for _, cover := range covers {
			held := holding[cover.Grantee]
			problems = append(problems, refused{
				revoke:       revoke,
				object:       object,
				kind:         kind,
				cover:        cover,
				own:          cover.Grantee == role,
				everyAccount: everyAccount(current, cover.Grantee) || (held.everyAccount && held.through == ""),
			}.err())
		}
	}
	return errors.Join(problems...)
}

// unreadHolderErrs refuses revoke where every account holds roles the read
// cannot name, and once for each principal the read did not read in full that
// is revoke's principal role or one of its holders in holding, as [Validate]
// says. kind is the word for role in a refusal ([principalKind]).
func unreadHolderErrs(
	current *catalog.Database, revoke schemamodel.Grant, object revokedObject, kind, role string, holding map[string]holder,
) []error {
	var problems []error
	what := fmt.Sprintf("a revoke of %s on %s from %q", strings.Join(revoke.Privileges, ", "), object, revoke.Role)
	if unread := current.EveryAccountHoldsUnread; unread != nil && len(unread.Roles) == 0 {
		problems = append(problems, fmt.Errorf(
			"every account holds roles whose memberships the read does not state: %s; so %s cannot be shown to take the privilege",
			unread.Cause, what))
	}
	for _, unread := range current.UnreadRoles {
		held, holds := holding[unread.Name]
		if !holds {
			continue
		}
		subject := fmt.Sprintf("%s %q holds %s,", kind, revoke.Role, unread.Name)
		remedy := "end the membership that passes " + unread.Name + " on, or leave the revoke out"
		switch {
		case unread.Name == role:
			problems = append(problems, fmt.Errorf(
				"the read did not read the privileges of %s %q in full: %s; so %s cannot be shown to take the privilege: leave the revoke out",
				kind, revoke.Role, unread.Cause, what))
			continue
		case held.everyAccount && held.through == "", held.everyAccount && held.through == publicGrantee:
			subject = "every account holds " + unread.Name + ","
			remedy = "leave the revoke out"
		case held.everyAccount:
			subject = fmt.Sprintf("every account holds %s through %s,", unread.Name, held.through)
		case held.through != role:
			subject = fmt.Sprintf("%s %q holds %s through %s,", kind, revoke.Role, unread.Name, held.through)
		}
		problems = append(problems, fmt.Errorf(
			"%s whose privileges the read did not read in full: %s; so %s cannot be shown to take the privilege: %s",
			subject, unread.Cause, what, remedy))
	}
	return problems
}

// principalKind is the word a refusal uses for the principal name: "login"
// where current reads a login's grant to it ([catalog.Grant.Login]), and
// "principal" where current describes roles and neither it nor desired
// describes one of that name, nor is it PUBLIC. Anything else is "role", the
// declaration's own word: a read that describes no roles cannot tell a role
// from another principal.
func principalKind(desired *schemamodel.Database, current *catalog.Database, name string) string {
	described := func() bool {
		return strings.EqualFold(name, publicGrantee) ||
			slices.ContainsFunc(current.Roles, func(role catalog.Role) bool { return role.Name == name }) ||
			desired != nil && slices.ContainsFunc(desired.Roles, func(role schemamodel.Role) bool { return role.Name == name })
	}
	switch {
	case slices.ContainsFunc(current.Grants, func(grant catalog.Grant) bool { return grant.Login && grant.Role == name }):
		return "login"
	case current.Roles != nil && !described():
		return "principal"
	default:
		return "role"
	}
}

// refused is a declared revoke on a table or a routine and one grant that
// keeps what it names.
type refused struct {
	revoke schemamodel.Grant
	// object is the table or the routine the revoke names.
	object revokedObject
	// kind is the word for the revoke's principal ([principalKind]).
	kind  string
	cover Cover
	// own reports a cover the revoke's principal holds itself.
	own bool
	// everyAccount reports a cover every account holds through no membership
	// a statement can end: PUBLIC where it is every account's grantee, and a
	// role [catalog.EveryAccountUnread.Roles] names.
	everyAccount bool
}

// err says which grant keeps what the revoke names, and where to revoke it,
// or for a grant the schema declares, that the schema gives the privilege on
// the whole database.
func (r refused) err() error {
	revoke, cover, own, object := r.revoke, r.cover, r.own, r.object
	principal := fmt.Sprintf("%s %q", r.kind, revoke.Role)
	if cover.OnTable {
		return r.objectErr()
	}
	noun := object.noun()
	if cover.Declared && own {
		return fmt.Errorf(
			"the schema grants %s to %s, which covers %s, so a revoke on the %s cannot take it: "+
				"grant the privilege on each %s that needs it instead of on the database",
			cover.Grant, principal, object, noun, noun)
	}
	if cover.Declared {
		return fmt.Errorf(
			"the schema grants %s to %s, which gives %s the privilege on %s, so a revoke on the %s cannot take it: "+
				"grant the privilege on each %s that needs it instead of on the database",
			cover.Grant, cover.Grantee, principal, object, noun, noun)
	}
	if cover.AlsoDeclared && own {
		return fmt.Errorf(
			"%s holds %s, which the schema grants too and which covers %s, so a revoke on the %s cannot take it: "+
				"grant the privilege on each %s that needs it instead of on the database",
			principal, cover.Grant, object, noun, noun)
	}
	if cover.AlsoDeclared {
		return fmt.Errorf(
			"%s holds %s, which the schema grants too and which gives %s the privilege on %s, "+
				"so a revoke on the %s cannot take it: grant the privilege on each %s that needs it instead of on the database",
			cover.Grantee, cover.Grant, principal, object, noun, noun)
	}
	if own {
		return fmt.Errorf(
			"%s holds %s, which covers %s, so a revoke on the %s cannot take it: "+
				"revoke %s from %q instead, or grant the privilege on each %s that needs it",
			principal, cover.Grant, object, noun, cover.Grant, revoke.Role, noun)
	}
	return fmt.Errorf(
		"%s holds %s, which gives %s the privilege on %s, so a revoke on the %s cannot take it: "+
			"revoke %s from %s instead, or grant the privilege on each %s that needs it",
		cover.Grantee, cover.Grant, principal, object, noun, cover.Grant, cover.Grantee, noun)
}

// objectErr is [refused.err] for a grant on the table or the routine itself,
// which another grantee holds or the schema grants to one.
func (r refused) objectErr() error {
	revoke, cover, object := r.revoke, r.cover, r.object
	principal := fmt.Sprintf("%s %q", r.kind, revoke.Role)
	// PUBLIC is every role's, through no membership a statement can end.
	membership := ", or end the membership that passes it on"
	if r.everyAccount {
		membership = ""
	}
	switch {
	case cover.Declared:
		return fmt.Errorf(
			"the schema grants %s to %s, which gives %s the privilege on %s, so a revoke from %q cannot take it: "+
				"leave the grant out%s",
			cover.Grant, cover.Grantee, principal, object, revoke.Role, membership)
	case cover.AlsoDeclared:
		return fmt.Errorf(
			"%s holds %s, which the schema grants too and which gives %s the privilege on %s, "+
				"so a revoke from %q cannot take it: leave the grant out%s",
			cover.Grantee, cover.Grant, principal, object, revoke.Role, membership)
	default:
		return fmt.Errorf(
			"%s holds %s, which gives %s the privilege on %s, so a revoke from %q cannot take it: "+
				"revoke %s from %s instead%s",
			cover.Grantee, cover.Grant, principal, object, revoke.Role, cover.Grant, cover.Grantee, membership)
	}
}

// names reports whether a revoke of privileges takes privilege.
func names(privileges []string, privilege string) bool {
	return slices.ContainsFunc(privileges, func(name string) bool {
		return isAll(name) || strings.EqualFold(strings.TrimSpace(name), strings.TrimSpace(privilege))
	})
}

// sameGrantee reports whether two grantees are one: a role by its exact name,
// and PUBLIC in any case, as MariaDB reports it in upper case whatever the
// GRANT wrote.
func sameGrantee(a, b string) bool {
	return a == b || (strings.EqualFold(a, publicGrantee) && strings.EqualFold(b, publicGrantee))
}

// isAll reports whether privilege is the keyword ALL, in either spelling.
func isAll(privilege string) bool {
	privilege = strings.ToUpper(strings.TrimSpace(privilege))
	return privilege == "ALL" || privilege == "ALL PRIVILEGES"
}

// onTable spells ALL in a revoke on a table as what ALL grants on a table of
// the target, tableAll, and keeps every other privilege as it is. An empty
// tableAll leaves ALL naming every privilege.
func onTable(privileges, tableAll []string) []string {
	if len(tableAll) == 0 || !slices.ContainsFunc(privileges, isAll) {
		return privileges
	}
	spelled := make([]string, 0, len(privileges)+len(tableAll))
	for _, privilege := range privileges {
		if isAll(privilege) {
			spelled = append(spelled, tableAll...)
			continue
		}
		spelled = append(spelled, privilege)
	}
	return spelled
}

// declares reports whether desired grants the privilege of a grant on a
// database, or ALL, to its grantee on the same database.
func declares(desired *schemamodel.Database, grant catalog.Grant) bool {
	return desired != nil && slices.ContainsFunc(desired.Grants, func(declared schemamodel.Grant) bool {
		return sameGrantee(declared.Role, grant.Role) && declared.OnSchema == grant.ObjectName &&
			names(declared.Privileges, grant.Privilege)
	})
}

// removed reports whether the plan removes a grant on a database: desired
// revokes the privilege there from the grant's grantee, or the grantee is a
// role desired declares and desired does not grant the privilege, or ALL,
// there. The grant comparison removes both, so neither keeps anything once the
// plan runs.
func removed(desired *schemamodel.Database, grant catalog.Grant) bool {
	if desired == nil {
		return false
	}
	there := func(declared schemamodel.Grant) bool {
		return declared.Role == grant.Role && declared.OnSchema == grant.ObjectName && names(declared.Privileges, grant.Privilege)
	}
	if slices.ContainsFunc(desired.RevokedGrants, there) {
		return true
	}
	declared := slices.ContainsFunc(desired.Roles, func(role schemamodel.Role) bool { return role.Name == grant.Role })
	return declared && !slices.ContainsFunc(desired.Grants, there)
}

// A covering grant needs its stored database pattern in the diagnostic.
// The same name without escapes can refer to a different grant.
func coveringDatabase(current *catalog.Database, grant catalog.Grant) string {
	if current.GrantDatabase != "" && !current.LiteralGrantDatabases && grant.DatabasePattern == "" {
		if pattern := mysqlgrants.DatabasePattern(grant.ObjectName); pattern != grant.ObjectName {
			return "`" + strings.ReplaceAll(pattern, "`", "``") + "`"
		}
	}
	return grant.ObjectName
}
