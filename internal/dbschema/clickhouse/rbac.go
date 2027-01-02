package clickhouse

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
)

// grantsQuery reads the grants this description owns: rows held by a ROLE, on
// the connected database, at database or table scope.
//
// Four properties of this statement are load-bearing, and each was measured on
// live clickhouse-server 24.10.4.191 and 26.7.3.19 rather than read off a
// manual.
//
// The projection names only the eight columns 24.10 has, but for is_wildcard.
// 26.7's system.grants has ten -- user_name, role_name, access_type,
// access_object, database, table, column, is_partial_revoke, grant_option,
// is_wildcard -- and 24.10 has that list without access_object and is_wildcard.
// A `SELECT *`, or a projection naming either of the two unasked, passes
// everything written against 26.7 and fails outright on 24.10, a line
// internal/capabilityprobe/cells.go declares and CI starts. is_wildcard is named
// where the server lists it ([grantScope]), because without it
// `GRANT SELECT ON db.logs_* TO r` reads as a grant on a table named logs_:
// both lines keep the prefix in table. What stands in its place on a server
// without it is in [grantScope]. [Reader.version] is carried for the diagnostic,
// see [Reader.onServer].
//
// A user's privileges are never read. system.grants holds users and roles in one
// table, discriminated by which of user_name and role_name is NULL. Without
// `user_name IS NULL AND role_name IS NOT NULL` a user's privileges enter the
// described set, and what a description carries is what a plan may revoke: where
// a user and a role share a name -- they are separate namespaces, so ClickHouse
// permits it -- Ptah would revoke from the user. This is the ownership boundary
// the PostgreSQL reader draws through pg_roles, drawn where ClickHouse puts it.
//
// Only the connected database is described. `database = ?` leaves out every
// other database's rows and, because a NULL compares equal to nothing, the
// global `*.*` rows as well. Those grants reach objects no declared schema
// describes; leaving them out of the read is what keeps them out of the
// revocable set, which is why the restriction is in the WHERE clause rather than
// applied to the answer.
//
// Column-scoped rows are left out for the same reason. `GRANT SELECT(id) ON
// db.t` records a row with column='id', a scope Ptah does not model --
// internal/clickhouserbac refuses a declared column privilege -- and reporting
// it without its column would describe a privilege the role does not hold.
//
// ifNull renders each projected string as a non-nullable String, so the scan
// targets are plain Go strings. The filters above already guarantee role_name
// and database are non-NULL; table is genuinely NULL for a database-wide grant,
// and the empty string is how internal/clickhouserbac's Scope spells that scope.
// toString is applied to access_type because the catalog stores the privilege as
// an enum; the name is what it reads back as, upper-cased whatever case the
// GRANT was written in.
//
// The alias on every projected expression is a name of its own rather than the
// source column's, and that is load-bearing rather than cosmetic: ClickHouse
// resolves an identifier in WHERE against the SELECT aliases FIRST, so a
// projection that aliased ifNull(role_name, …) back to role_name would make
// `role_name IS NOT NULL` test the ifNull expression — which is non-nullable
// and therefore never NULL — and the ownership filter above would silently
// become a no-op. Measured on 26.7.3.19 against a server holding 349 rows in
// system.grants, of which 278 belong to roles:
//
//	SELECT count() FROM system.grants WHERE role_name IS NOT NULL          278
//	SELECT ifNull(role_name,'') AS role_name FROM system.grants
//	  WHERE role_name IS NOT NULL                                          349
//
// The second is every row in the table, users included. Distinct aliases are
// what keep each filter naming the catalog column it means.
func grantsQuery(scope string) string {
	return `
	SELECT
		ifNull(role_name, '') AS grantee,
		toString(access_type) AS privilege,
		ifNull(database, '')  AS database_name,
		ifNull(table, '')     AS table_name,
		is_partial_revoke,
		grant_option,
		` + scope + ` AS scope
	FROM system.grants
	WHERE user_name IS NULL
	  AND role_name IS NOT NULL
	  AND database = ?
	  AND ifNull(` + columnScopeColumn + `, '') = ''
	ORDER BY grantee, table_name, privilege
`
}

// The answers of a grant scope for what one row's table column names.
const (
	scopeObject    uint8 = iota // the table, or the whole database
	scopeWildcard               // a prefix of names
	scopeUndecided              // either, on a server that does not say which
)

// markedGrantScope and namedGrantScope are the expressions that say what a row
// of system.grants names.
//
// A server that lists is_wildcard answers by itself. 24.10 takes a wildcard
// grant and stores it, and the only surface that shows the `*` is SHOW GRANTS,
// which this reader does not ask. There a row on a table the server holds is
// read as a grant on that table, and a row on a name nothing has is undecided:
// it is a wildcard grant, or a grant on a table that does not exist, and
// revoking it by name is wrong for the first and changes nothing anybody can
// use for the second.
var (
	markedGrantScope = fmt.Sprintf("if(is_wildcard, %d, %d)", scopeWildcard, scopeObject)
	namedGrantScope  = fmt.Sprintf("if(ifNull(table, '') = '' OR (ifNull(database, ''), ifNull(table, '')) IN "+
		"(SELECT database, name FROM system.tables), %d, %d)", scopeObject, scopeUndecided)
)

// grantScope is the expression for this server: markedGrantScope where
// system.grants tells a grant on every table whose name begins with a prefix
// from a grant on one table, and namedGrantScope elsewhere. The question
// goes to system.columns rather than to the server's version for the reason
// [Reader.declaredWorkloadRows] gives: the server lists a column there only to
// an account that may read it.
func (r *Reader) grantScope(ctx context.Context) (string, error) {
	var column string
	err := r.db.QueryRowContext(ctx, `SELECT name FROM system.columns `+
		`WHERE database = 'system' AND table = 'grants' AND name = 'is_wildcard'`).Scan(&column)
	if errors.Is(err, sql.ErrNoRows) {
		return namedGrantScope, nil
	}
	if err != nil {
		return "", fmt.Errorf("clickhouse: look up how the server marks wildcard grants%s: %w", r.onServer(), err)
	}
	return markedGrantScope, nil
}

// columnScopeColumn is system.grants' column-scope column, quoted because
// `column` is a word an unquoted identifier position should not have to argue
// about.
const columnScopeColumn = "`column`"

// rolesQuery reads every role the server has.
//
// system.roles is exactly (name, id, storage) on both measured lines. A
// ClickHouse role carries no attributes at all -- no LOGIN, PASSWORD,
// SUPERUSER, CREATEDB, CREATEROLE, INHERIT or REPLICATION, and
// `CREATE ROLE ... COMMENT 'x'` is a syntax error (Code 62) -- so a name and its
// storage is the whole of what there is to read. The id is not read because
// nothing in Ptah's model can hold it.
//
// The read is over system.roles alone. system.users is never queried, here or
// anywhere else in this reader: it is where ClickHouse keeps auth_params, and
// `SHOW CREATE USER` renders `IDENTIFIED WITH ...`. A description that never
// asks cannot leak a credential into a plan, a log or a diff.
const rolesQuery = `
	SELECT name, storage
	FROM system.roles
	ORDER BY name
`

// configuredRoleStorage is the system.roles.storage value of a role defined in
// the server's configuration files rather than by SQL.
//
// Measured on 26.7.3.19: a role created with CREATE ROLE reports
// 'local_directory', and the manual's other value is 'users_xml' for a role
// declared in users.xml. That container held no users_xml role, so what a
// DROP ROLE against one answers is unmeasured -- which is the argument for
// keeping such a role out of the description rather than for relying on the
// server to refuse. Ptah manages what SQL owns.
const configuredRoleStorage = "users_xml"

// readRBACInto fills the description's roles and grants.
//
// Grants are read first because the roles the description defines are derived
// from them, and from the row policies and the settings profiles schema holds
// already ([namedRoles]): a role is described exactly when one of these names
// it, which is the rule the PostgreSQL reader states as "a role is described
// exactly when some other statement in the same description can name it". Taking
// the set from what the read describes rather than re-deriving it in SQL is what
// keeps the two from disagreeing about scope.
func (r *Reader) readRBACInto(ctx context.Context, dbName string, schema *catalog.Database) error {
	return r.readDatabasePrivileges(ctx, []string{dbName}, schema)
}
func (r *Reader) readDatabasePrivileges(ctx context.Context, names []string, schema *catalog.Database) error {
	scope, err := r.grantScope(ctx)
	if err != nil {
		return err
	}
	var grants []catalog.Grant
	for _, dbName := range names {
		part, err := r.readGrants(ctx, dbName, scope)
		if err != nil {
			return err
		}
		grants = append(grants, part...)
	}
	described, outOfScope, err := r.readRoles(ctx, grants, schema.FeatureObjects)
	if err != nil {
		return err
	}
	memberships, err := r.readRoleMemberships(ctx)
	if err != nil {
		return err
	}
	schema.Grants = grants
	schema.Roles = described
	schema.RolesOutOfScope = outOfScope
	schema.RoleMemberships = memberships
	return nil
}

// roleMembershipsQuery reads the roles granted to a role, with the admin
// option. system.role_grants holds one row per grantee, and a row whose
// role_name is NULL is a grant to a user, which Ptah does not manage. Measured
// on clickhouse-server 26.10: a role granted to a role fills role_name and
// leaves user_name NULL.
const roleMembershipsQuery = `
	SELECT granted_role_name, role_name, with_admin_option
	FROM system.role_grants
	WHERE role_name IS NOT NULL
	ORDER BY granted_role_name, role_name
`

// readRoleMemberships reads the role-in-role edges the server holds. The read
// is not scoped to the described roles: a membership is a property of the
// server's role graph, and the comparison decides which edges it manages.
func (r *Reader) readRoleMemberships(ctx context.Context) ([]catalog.RoleMembership, error) {
	rows, err := r.db.QueryContext(ctx, roleMembershipsQuery)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: read role memberships%s: %w", r.onServer(), err)
	}
	defer rows.Close()

	memberships := make([]catalog.RoleMembership, 0)
	for rows.Next() {
		var (
			role, member string
			admin        uint8
		)
		if err := rows.Scan(&role, &member, &admin); err != nil {
			return nil, fmt.Errorf("clickhouse: scan role membership%s: %w", r.onServer(), err)
		}
		memberships = append(memberships, catalog.RoleMembership{Role: role, Member: member, AdminOption: admin != 0})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("clickhouse: read role memberships%s: %w", r.onServer(), err)
	}
	return memberships, nil
}

// readGrants reads the grants of one database.
//
// A row that subtracts rather than adds is reported rather than dropped:
// `GRANT SELECT ON db.* TO r` followed by `REVOKE SELECT ON db.t FROM r` leaves
// two rows, the second with is_partial_revoke = 1, and dropping it would
// describe a role whose effective privileges are quietly narrower than the
// description says. Ptah plans no such shape; see catalog.Grant.IsPartialRevoke
// for why reporting it is still the reader's job. A wildcard grant is reported
// for the same reason, marked with catalog.Grant.Wildcard. A row the server
// leaves undecided ([grantScope]) is marked with
// catalog.Grant.UndescribedObject, so no comparison takes it away, and named in
// a warning.
func (r *Reader) readGrants(ctx context.Context, dbName, scopeExpression string) ([]catalog.Grant, error) {
	rows, err := r.db.QueryContext(ctx, grantsQuery(scopeExpression), dbName)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: read grants%s: %w", r.onServer(), err)
	}
	defer rows.Close()

	var grants []catalog.Grant
	var undecided []string
	for rows.Next() {
		var (
			role, privilege, database, table  string
			partialRevoke, grantOption, scope uint8
		)
		if err := rows.Scan(&role, &privilege, &database, &table, &partialRevoke, &grantOption, &scope); err != nil {
			return nil, fmt.Errorf("clickhouse: scan grant%s: %w", r.onServer(), err)
		}
		grant := liveGrant(role, privilege, database, table, grantOption, partialRevoke)
		switch scope {
		case scopeWildcard:
			grant.Wildcard = true
		case scopeUndecided:
			if grant.IsPartialRevoke {
				break
			}
			grant.UndescribedObject = true
			undecided = append(undecided, fmt.Sprintf("%s on %s.%s to %s", privilege, database, table, role))
		}
		grants = append(grants, grant)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("clickhouse: read grants%s: %w", r.onServer(), err)
	}
	if len(undecided) > 0 {
		slog.Warn("clickhouse: these grants name no table of the database, and system.grants does not say whether each "+
			"is on one table or on every table whose name begins with that name, so Ptah plans nothing for them; "+
			"SHOW GRANTS FOR the role shows which", "database", dbName, "grants", undecided)
	}
	return grants, nil
}

// liveGrant builds the description of one system.grants row.
//
// ClickHouse has no object-type keyword — the shape of the two-part pattern IS
// the object type, `db`.`t` against `db`.* — so the kind is read off the table
// column rather than off a keyword. Ptah models a ClickHouse database as a
// schema, which is what makes a database-wide grant a SCHEMA grant here.
//
// WHERE the database lands is not a free choice, and getting it wrong is not a
// cosmetic difference. catalog.Grant carries a schema-scoped target in
// ObjectName with Schema empty — that is what Grant.QualifiedTarget returns,
// what the PostgreSQL reader writes, and what every shared consumer reads:
// compare.grantRefFromDatabase, dbschematogo.convertGrants and
// schemascope.dbGrantAllowed all take a SCHEMA grant's target out of
// ObjectName. An earlier version of this reader put the database in Schema and
// left ObjectName empty. Measured live: the declared and live halves then never
// keyed equal, so one declared `on_schema` grant was reported as added AND
// removed on every run, the REVOKE it produced carried an empty scope and the
// render refused it — and any `db.*` row held by anyone at all made
// `ptah db read` exit 2 against that database.
func liveGrant(role, privilege, database, table string, grantOption, partialRevoke uint8) catalog.Grant {
	grant := catalog.Grant{
		Role:            role,
		Privilege:       privilege,
		ObjectType:      "TABLE",
		Schema:          database,
		ObjectName:      table,
		WithOption:      grantOption != 0,
		IsPartialRevoke: partialRevoke != 0,
	}
	if table == "" {
		grant.ObjectType = "SCHEMA"
		grant.Schema = ""
		grant.ObjectName = database
	}
	return grant
}

// readRoles reads system.roles and partitions it into the roles this
// description defines and the roles it deliberately does not.
//
// Two reasons put a role in the second list, and they are different facts:
//
//   - Nothing this read described names it: no grant, no row policy and no
//     settings profile; see [namedRoles]. The description would otherwise
//     create a role nothing else in it refers to, and ClickHouse roles are
//     server-wide, so on a shared server it would name every other tenant's
//     roles as well. That is the rule stokaro/ptah#1267 established for
//     PostgreSQL, applied to the catalog ClickHouse keeps roles in.
//   - It is defined in the server's configuration rather than by SQL
//     (see [configuredRoleStorage]). SQL does not own it, so Ptah does not
//     describe it -- even when it holds a described grant.
//
// The lists partition system.roles, which is the property a comparator depends
// on: "not described" and "not present" stay different answers, so nothing plans
// a CREATE ROLE for a role the server already has. Granting to a role that does
// not exist fails at Code 511 (UNKNOWN_ROLE), so that distinction is what stands
// between a plan and a refused statement.
func (r *Reader) readRoles(ctx context.Context, grants []catalog.Grant, objects schemaext.Objects) (described, outOfScope []catalog.Role, err error) {
	named, err := namedRoles(objects, grants)
	if err != nil {
		return nil, nil, err
	}
	rows, err := r.db.QueryContext(ctx, rolesQuery)
	if err != nil {
		return nil, nil, fmt.Errorf("clickhouse: read roles%s: %w", r.onServer(), err)
	}
	defer rows.Close()

	for rows.Next() {
		var name, storage string
		if err := rows.Scan(&name, &storage); err != nil {
			return nil, nil, fmt.Errorf("clickhouse: scan role%s: %w", r.onServer(), err)
		}
		role := liveRole(name)
		if storage == configuredRoleStorage || !named[name] {
			outOfScope = append(outOfScope, role)
			continue
		}
		described = append(described, role)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("clickhouse: read roles%s: %w", r.onServer(), err)
	}
	return described, outOfScope, nil
}

// liveRole renders one system.roles row as the shared role model.
//
// Every attribute catalog.Role carries beyond the name is a PostgreSQL notion
// ClickHouse has no column for, so they stay false -- and internal/clickhouserbac
// refuses a declaration that sets one, rather than dropping it, so the two ends
// agree that the attributes do not exist.
//
// Inherit is the exception and is reported true because it is true: a ClickHouse
// role always inherits from the roles granted to it, there is no NOINHERIT to
// read, and the annotation parser defaults a declared role to inherit=true. A
// live read of false would make every role differ from its own declaration.
func liveRole(name string) catalog.Role {
	return catalog.Role{Name: name, Inherit: true, PasswordState: catalog.RolePasswordAbsent}
}

// namedRoles is the set of names the described grants, row policies and settings
// profiles give a role by. A grant that a description leaves out, a wildcard one
// or one on an object no table read names, names no role in it. A policy and a
// profile may name a user as well, which is no role of the read.
func namedRoles(objects schemaext.Objects, grants []catalog.Grant) (map[string]bool, error) {
	names := make(map[string]bool, len(grants))
	for _, grant := range grants {
		if !grant.Wildcard && !grant.UndescribedObject {
			names[grant.Role] = true
		}
	}
	all, err := objects.All()
	if err != nil {
		return nil, err
	}
	for _, object := range all {
		namer, ok := object.Value.(schemaext.RoleNamer)
		if !ok {
			continue
		}
		for _, name := range namer.NamedRoles() {
			names[name] = true
		}
	}
	return names, nil
}

// onServer names the server version in a diagnostic, when the reader was told
// one.
//
// The RBAC reads are the one place in this reader where a failure is more likely
// to be a fact about the version than about the database: they name catalog
// columns, and system.grants grew two of them between the two release lines this
// repository declares. A bare "unknown identifier" sends a reader looking at the
// schema; the version is what points at the catalog instead. A reader built
// without a version prints no clause rather than an empty pair of quotes.
func (r *Reader) onServer() string {
	if r.version == "" {
		return ""
	}
	return fmt.Sprintf(" on server %q", r.version)
}

// accessDeniedCode is what ClickHouse answers when the connected account may
// not read a system table.
//
// Measured on 26.7.3.19 with an account holding only SELECT, SHOW TABLES and
// SHOW COLUMNS on one database, both RBAC catalogs answer the same way while
// system.tables answers normally:
//
//	Code: 497. DB::Exception: lowpriv: Not enough privileges. To execute this
//	query, it's necessary to have the grant SELECT for at least one column on
//	system.grants. (ACCESS_DENIED)
const accessDeniedCode = 497

// isAccessDenied reports whether err is the server refusing the read for want
// of privilege, rather than any other failure.
//
// It matches on the driver's own exception type and code, never on the message.
// A message match would also fire on an unrelated failure whose text happened
// to contain the words, and this predicate decides whether a failed read is
// downgraded to a gap in the description or fails the command — the one place a
// false positive turns a real error into silence.
func isAccessDenied(err error) bool {
	if exception, ok := errors.AsType[*clickhousedriver.Exception](err); ok {
		return exception.Code == accessDeniedCode
	}
	return false
}

// unknownTableCode is what ClickHouse answers for a table it does not have,
// or one the connected account may not see.
const unknownTableCode = 60

// isUnknownTable reports whether err is the server answering that a table
// does not exist. Matched on the driver's exception code for the reason
// isAccessDenied gives.
func isUnknownTable(err error) bool {
	if exception, ok := errors.AsType[*clickhousedriver.Exception](err); ok {
		return exception.Code == unknownTableCode
	}
	return false
}
