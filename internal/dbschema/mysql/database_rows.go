package mysql

import (
	"context"
	"maps"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/internal/mysqlgrants"
	"ptah.run/internal/mysqlname"
	"ptah.run/internal/rowaccess"
)

// databaseRows are the database-level grant rows the roles hold: by role, the
// database name each row names and the privileges it holds, in upper case. A
// grant on a database name pattern, such as GRANT SELECT ON `cs%`.*, names no
// database the read describes, so the grants on the database leave it out,
// and a role whose member reads every table there would read as holding
// nothing. A nil value is a read that did not establish the rows.
//
// The rows feed two readers that answer different questions on purpose.
// [databaseRows.patternGrants] is what the revoke refusal reads, and it
// reports every pattern that reaches a database, since a revoke under any of
// them may be undone. [databaseRows.databaseAccess] is what the security
// analysis reads, and it reports only the row the server applies.
type databaseRows struct {
	options mysqlgrants.Options
	held    map[string]map[string][]string
	// revoked are the partial revokes, by role and privilege: the databases a
	// REVOKE took the privilege from while the role keeps it on every other
	// database. They exist only under partial_revokes.
	revoked map[string]map[string][]string
}

// readDatabaseRows reads every database-level row of every account
// [readGrantee] names, every role and every login on host %, the rows on a
// database's own name and the rows on a pattern alike, from source. A
// source that reads the grant tables is MariaDB's
// ([mysqlgrants.Options.MariaDB]).
//
// MySQL with partial_revokes ON reads "%" and "_" in a database name as the
// characters themselves, so a pattern grant reaches no other database there:
// measured on MySQL 8.4.13, after GRANT SELECT ON `wc%`.*, a member is refused
// wc1.t. MariaDB has no such setting. A role's row on a name holding them
// still reaches a database it equals without case, as
// [mysqlgrants.Options.RoleRowReaches] says, so the rows are read there too,
// and so are the partial revokes ([Reader.readPartialRevokes]).
func (r *Reader) readDatabaseRows(ctx context.Context, source grantSource) (*databaseRows, error) {
	options, err := mysqlgrants.ReadOptions(ctx, r.db)
	if err != nil {
		return nil, err
	}
	options.MariaDB = source.tables
	rows := &databaseRows{options: options, held: make(map[string]map[string][]string)}
	grantee := readGrantee(source)
	if options.LiteralDatabaseNames {
		rows.revoked, err = r.readPartialRevokes(ctx, grantee)
		if err != nil {
			return nil, err
		}
	}
	query := databaseRowQuery(grantee)
	if source.tables {
		query = mariaDBDatabaseRowQuery(grantee, source.databaseColumns)
	}
	result, err := r.db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer result.Close()
	for result.Next() {
		var role, name, privilege string
		if err := result.Scan(&role, &name, &privilege); err != nil {
			return nil, err
		}
		if rows.held[role] == nil {
			rows.held[role] = make(map[string][]string)
		}
		rows.held[role][name] = append(rows.held[role][name], strings.ToUpper(strings.TrimSpace(privilege)))
	}
	if err := result.Err(); err != nil {
		return nil, err
	}
	return rows, nil
}

// databaseRowQuery projects one row per privilege a role holds through a
// database-level grant row. It joins the complete account, as [grantQuery]
// does, so a login that shares a role's user name on another host lends the
// role none of its rows.
func databaseRowQuery(grantee string) string {
	return `
		SELECT u.user AS role_name, sp.TABLE_SCHEMA, sp.PRIVILEGE_TYPE
		FROM information_schema.SCHEMA_PRIVILEGES AS sp
		JOIN mysql.user AS u ON ` + granteeMatchesAccount("sp.GRANTEE") + `
		WHERE ` + grantee + `
			  AND u.user NOT LIKE 'mysql.%'
		ORDER BY role_name, sp.TABLE_SCHEMA, sp.PRIVILEGE_TYPE`
}

// readPartialRevokes reads, for each role, the databases a partial revoke
// takes each privilege from.
//
// Under partial_revokes, `REVOKE SELECT ON app.* FROM r` from a role holding
// SELECT ON *.* leaves the global grant and records a restriction:
// measured on MySQL 8.4.13 and 26.10.0, mysql.user.User_attributes then holds
// {"Restrictions": [{"Database": "app", "Privileges": ["SELECT"]}]}, SHOW
// GRANTS prints the REVOKE, and a session with r active is refused with Error
// 1142 on every table of app while it reads every other database. The global
// grant itself, in mysql.user, says nothing of it.
func (r *Reader) readPartialRevokes(ctx context.Context, grantee string) (map[string]map[string][]string, error) {
	rows, err := r.db.QueryContext(ctx, `
		SELECT u.user AS role_name, restriction.database_name, privilege.name
		FROM mysql.user AS u,
			JSON_TABLE(u.User_attributes, '$.Restrictions[*]' COLUMNS (
				database_name VARCHAR(64) PATH '$.Database',
				privileges JSON PATH '$.Privileges')) AS restriction,
			JSON_TABLE(restriction.privileges, '$[*]' COLUMNS (name VARCHAR(64) PATH '$')) AS privilege
		WHERE `+grantee+`
			  AND u.user NOT LIKE 'mysql.%'
		ORDER BY role_name, restriction.database_name, privilege.name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	revoked := make(map[string]map[string][]string)
	for rows.Next() {
		var role, database, privilege string
		if err := rows.Scan(&role, &database, &privilege); err != nil {
			return nil, err
		}
		if revoked[role] == nil {
			revoked[role] = make(map[string][]string)
		}
		revoked[role][privilege] = append(revoked[role][privilege], database)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return revoked, nil
}

// withoutPartialRevokes is everywhere, the grants on every database, less
// what a partial revoke takes from a database of databases: such a grant is
// held on each of databases the revoke leaves it, one entry per database,
// and the others hold as they are. A role a revoke leaves no database of them
// holds none of it there.
//
// A partial revoke takes the privilege from the role's own grant only: a
// session with another role active that holds the privilege on every
// database reads the database, measured on MySQL 8.4.13 and 26.10.0. So the
// entry stays the role's, and reaches its members as the grant does.
func (d *databaseRows) withoutPartialRevokes(everywhere []catalog.WideGrant, databases []string) []catalog.WideGrant {
	if everywhere == nil || d == nil || len(d.revoked) == 0 {
		return everywhere
	}
	same := mysqlname.NamesOf(d.options.FoldCase)
	kept := make([]catalog.WideGrant, 0, len(everywhere))
	for _, grant := range everywhere {
		takenFrom := func(database string) bool {
			return slices.ContainsFunc(d.revoked[grant.Role][grant.Privilege], func(name string) bool { return same.Same(name, database) })
		}
		if !slices.ContainsFunc(databases, takenFrom) {
			kept = append(kept, grant)
			continue
		}
		for _, database := range databases {
			if !takenFrom(database) {
				grant.Schema = database
				kept = append(kept, grant)
			}
		}
	}
	return kept
}

// mariaDBDatabaseRowQuery is [databaseRowQuery] read from MariaDB's mysql.db,
// as [grantSource] says why: a role that holds another lists the other's rows
// as its own in SCHEMA_PRIVILEGES.
func mariaDBDatabaseRowQuery(grantee string, databaseColumns []globalTablePrivilege) string {
	return `
		SELECT u.user AS role_name, granted.object_schema, granted.privilege
		FROM (
			` + mariaDBDatabasePrivilegeRows(databaseColumns) + `
		) AS granted
		JOIN mysql.user AS u ON u.user = granted.grantee_user AND u.host = granted.grantee_host
		WHERE ` + grantee + `
			  AND u.user NOT LIKE 'mysql.%'
		ORDER BY role_name, granted.object_schema, granted.privilege`
}

// patternGrants are the table and routine privileges each role holds on each
// of databases through a row on another name that reaches it, one grant per
// privilege, reported as wide on the database it reaches: a REVOKE on one
// table or one routine takes none of it. Measured on MySQL 8.4.13 and MariaDB
// 11.8.9, after GRANT SELECT ON `wc%`.*, a member reads wc1.t and REVOKE
// SELECT ON wc1.t fails with Error 1147; after GRANT EXECUTE ON `rvp%`.*,
// REVOKE EXECUTE ON FUNCTION rvp1.f fails with Error 1403 and the role keeps
// executing f. A privilege no grant on a table or a routine names, such as
// EVENT, is left out, as [Reader.readWideGrants] leaves it out.
//
// Every row that reaches the database is reported, including one the server
// does not apply because another row shadows it: the refusal must not plan a
// revoke that a pattern undoes once the row shadowing it is gone, so it fails
// closed. [mysqlgrants.Options.RoleRowReaches] decides which rows reach it,
// as the server's privilege check does for a role; SQL LIKE disagrees with
// that check on a multi-byte name and, on MySQL under NO_BACKSLASH_ESCAPES, on
// an escaped wildcard.
func (d *databaseRows) patternGrants(databases []string) []catalog.WideGrant {
	if d == nil {
		return nil
	}
	same := mysqlname.NamesOf(d.options.FoldCase)
	grants := make([]catalog.WideGrant, 0)
	for _, database := range databases {
		for _, role := range slices.Sorted(maps.Keys(d.held)) {
			for _, name := range slices.Sorted(maps.Keys(d.held[role])) {
				if same.Same(name, database) || (!d.options.LiteralDatabaseNames && same.Same(name, mysqlgrants.DatabasePattern(database))) || !d.options.RoleRowReaches(name, database) {
					continue
				}
				for _, privilege := range d.held[role][name] {
					if coversOneObject(privilege) {
						grants = append(grants, catalog.WideGrant{
							Role: role, Privilege: privilege, Grant: privilege + " ON " + quoteMySQLIdentifier(name) + ".*", Schema: database,
						})
					}
				}
			}
		}
	}
	return grants
}

// databaseAccess is the access to the rows of every table of each of
// databases that a database-level row gives each role, the subject, when the
// server applies that row to the subject's session.
//
// The server applies one database-level row of all those a session holds,
// as [mysqlgrants.Options.ApplyingRows] says, so whether a role's row reaches
// its member depends on the member's other rows. That holds for a row on the
// database's own name too: a name holding "_", such as app_db, is a pattern
// to the server, and on MySQL `app%` sorts before it and wins. So the access
// of every row is decided here, the database's own included, and
// [catalog.Database.SchemaGrantsInWideAccess] tells the security analysis to
// leave the grants on the database out.
//
// Each role in roles, each role holding a row and PUBLIC where a role is
// granted to it are subjects, and a subject's session holds its own rows and
// those of every role it inherits through memberships. That is the session with the subject active, which MariaDB
// looks up alone and ORs with PUBLIC's, itself a subject. On MySQL the
// session's account and any other active role add their rows to the same
// lookup, and those may shadow the row or be applied instead; the account's
// rows are no role's, and the read does not measure them.
//
// Where the order of the rows cannot be established, every row that may
// apply is reported with all it holds, as [databaseRows.subjectAccess] says
// why. Each entry is the read or the write access one row gives. A row on another name is named
// by the privileges of that row that give it, in the words a REVOKE of it
// uses; a row on the database's own name is named by no source, as the grants
// on the database are not.
func (d *databaseRows) databaseAccess(databases []string, roles []catalog.Role, memberships []catalog.RoleMembership) []catalog.WideAccess {
	if d == nil {
		return nil
	}
	subjects := slices.Collect(maps.Keys(d.held))
	for _, role := range roles {
		subjects = append(subjects, role.Name)
	}
	// PUBLIC is no described role, and it holds the rows of the roles granted
	// to it even where it holds none of its own.
	if slices.ContainsFunc(memberships, func(membership catalog.RoleMembership) bool { return membership.Member == publicGrantee }) {
		subjects = append(subjects, publicGrantee)
	}
	slices.Sort(subjects)
	access := make([]catalog.WideAccess, 0)
	for _, database := range databases {
		for _, subject := range slices.Compact(subjects) {
			access = append(access, d.subjectAccess(database, subject, inheritedRoles(subject, memberships))...)
		}
	}
	return access
}

// statesOwnRows reports whether [databaseRows.databaseAccess] decides the
// access of the rows on each database's own name, which it does wherever the
// rows were read: under partial_revokes too, a role's row on the database's
// own name gives way to another spelling of it ([mysqlgrants.Options.ApplyingRows]).
func (d *databaseRows) statesOwnRows() bool {
	return d != nil
}

// subjectAccess is [databaseRows.databaseAccess] for one subject, whose
// session holds the rows of holders.
//
// Where [mysqlgrants.Options.ApplyingRows] returns several rows, the server
// applies one of them and the read cannot tell which, so every privilege any
// of them holds counts, each named by its own row. The analysis is a warning,
// and one that leaves out what the server may grant tells the reader a role
// is narrower than it may be. MariaDB orders SELECT ON `%_bc`.* and INSERT ON
// `_%bc`.* by an unstable sort: on MariaDB 11.8.9, of two roles holding both
// grants, one was measured reading the database and the other writing it.
//
// The session privilege check settles the same doubt the other way and
// credits only what all the rows hold, since a privilege it credits wrongly
// hides an object from a comparison. The revoke refusal reads every row that
// matches, applied or not, as [databaseRows.patternGrants] says. Each errs
// toward the side its caller can afford.
func (d *databaseRows) subjectAccess(database, subject string, holders []string) []catalog.WideAccess {
	var names []string
	for _, holder := range holders {
		names = slices.AppendSeq(names, maps.Keys(d.held[holder]))
	}
	same := mysqlname.NamesOf(d.options.FoldCase)
	var access []catalog.WideAccess
	for _, name := range d.options.ApplyingRows(mysqlgrants.RoleLookup, database, names) {
		own := same.Same(name, database)
		for _, holder := range holders {
			for _, held := range accessOf(holder, quoteMySQLIdentifier(name)+".*", slices.Clone(d.held[holder][name])) {
				held.Schema, held.Subject = database, subject
				if own {
					held.Source = ""
				}
				access = append(access, held)
			}
		}
	}
	return access
}

// inheritedRoles is subject and every role it holds through memberships,
// directly or through a chain of them, sorted.
func inheritedRoles(subject string, memberships []catalog.RoleMembership) []string {
	seen := map[string]bool{subject: true}
	queue := []string{subject}
	for len(queue) > 0 {
		member := queue[0]
		queue = queue[1:]
		for _, membership := range memberships {
			if membership.Member == member && !seen[membership.Role] {
				seen[membership.Role] = true
				queue = append(queue, membership.Role)
			}
		}
	}
	return slices.Sorted(maps.Keys(seen))
}

// accessOf is the read and the write access that privileges, held by role on
// the objects on names, give: an entry for each that any of them gives,
// whose source names those privileges alone, in the order
// [globalTablePrivileges] lists them.
func accessOf(role, on string, privileges []string) []catalog.WideAccess {
	slices.SortStableFunc(privileges, func(a, b string) int { return tablePrivilegeRank(a) - tablePrivilegeRank(b) })
	var read, write []string
	for _, privilege := range slices.Compact(privileges) {
		reads, writes := rowaccess.Of(privilege)
		if reads {
			read = append(read, privilege)
		}
		if writes {
			write = append(write, privilege)
		}
	}
	var access []catalog.WideAccess
	if len(read) > 0 {
		access = append(access, catalog.WideAccess{Role: role, Read: true, Source: strings.Join(read, ", ") + " ON " + on})
	}
	if len(write) > 0 {
		access = append(access, catalog.WideAccess{Role: role, Write: true, Source: strings.Join(write, ", ") + " ON " + on})
	}
	return access
}

// tablePrivilegeRank is privilege's place in [globalTablePrivileges], after
// every one of them for another privilege.
func tablePrivilegeRank(privilege string) int {
	rank := slices.IndexFunc(globalTablePrivileges, func(held globalTablePrivilege) bool { return held.privilege == privilege })
	if rank < 0 {
		return len(globalTablePrivileges)
	}
	return rank
}
