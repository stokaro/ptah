package sqlschema

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/pgprivilege"
	"ptah.run/internal/privilegefold"
	"ptah.run/internal/tableref"
)

// expandGrantedAll replaces ALL in a GRANT with the privileges it names on a
// routine, which is the same on every release of a server: EXECUTE on
// PostgreSQL, and EXECUTE and ALTER ROUTINE on the MySQL family, as the
// source platform's descriptor lists it. A table's ALL depends on the server
// version, so a GRANT ALL on any other kind keeps the spelling.
func expandGrantedAll(privileges []string, objectType, sourcePlatform string) []string {
	kind := strings.ToUpper(objectType)
	if !routineObjectTypes[kind] {
		return privileges
	}
	all := pgprivilege.All(objectType)
	if described, found := platform.Lookup(sourcePlatform); found && described.AllPrivileges.All(kind) != nil {
		all = described.AllPrivileges.All(kind)
	}
	expanded := make([]string, 0, len(privileges))
	for _, privilege := range privileges {
		if strings.EqualFold(privilege, allPrivileges) {
			expanded = append(expanded, all...)
			continue
		}
		expanded = append(expanded, privilege)
	}
	return expanded
}

// allPrivileges is the keyword GRANT and REVOKE spell for every privilege on
// their object.
const allPrivileges = "ALL"

// routineObjectTypes are the target kinds that name a function or procedure.
var routineObjectTypes = map[string]bool{"FUNCTION": true, "PROCEDURE": true, "ROUTINE": true}

// normalizeGrantee spells PUBLIC the way the catalog reports it. PUBLIC is a
// keyword for every role rather than a role. An unquoted spelling in any case
// means the keyword, and so does the quoted lower-case "public": measured on
// PostgreSQL 18, CREATE ROLE "public" is refused as reserved and GRANT ... TO
// "public" writes the PUBLIC entry of the ACL.
//
// On the PostgreSQL family that is every spelling [roleName] folds to
// `public`, which also covers CockroachDB 26.3.2 reading GRANT ... TO "PUBLIC"
// as the keyword. Any other name there is the role [roleName] resolves.
//
// A bracketed name is quoted too, on SQL Server. Measured on SQL Server 2025,
// [public] reaches the fixed role public under any collation, and on a
// case-sensitive database [Public] names a role of its own, which that
// database accepts beside public. [PUBLIC] keeps its meaning as PUBLIC: it
// names public on a case-insensitive database, and the read refuses a
// database that holds a role of that name.
//
// On a server that ignores trailing spaces when it compares names (the
// descriptor's Names.TrailingSpacesIgnored), the grantee is read without
// them, as the server reads it: [r ] is the role r, and [public ] the fixed
// role public. Other white space around the name is refused there, matching
// the SQL Server reader's restriction on principal names.
// On a server that keeps trailing spaces, the grant keeps the complete name.
//
// Where PUBLIC names only a role of that name (the descriptor's
// PublicNamesARole), there is no keyword, and a grantee keeps the case it was
// written in, quoted or not: MySQL compares role names by case, so `TO public`
// grants to the role public and `TO PUBLIC` to a role named PUBLIC. Measured
// on MySQL 8.4.13, `CREATE ROLE public; GRANT SELECT ON t1 TO public` grants
// to public, and SHOW GRANTS FOR public lists it (stokaro/ptah#6869).
func normalizeGrantee(sourcePlatform, role string) (string, error) {
	names := factsOf(sourcePlatform).names
	if names.PublicKeyword {
		name := roleName(sourcePlatform, role)
		if name == "public" {
			return "PUBLIC", nil
		}
		return pgprivilege.SQLRole(name, strings.HasPrefix(strings.TrimSpace(role), `"`))
	}
	normalized := normalizeSQLIdentifier(sourcePlatform, role)
	if names.TrailingSpacesIgnored {
		normalized = strings.TrimRight(normalized, " ")
		if trimmed := strings.TrimSpace(normalized); trimmed != normalized {
			return "", fmt.Errorf("%w: the grantee %s uses surrounding white space that Ptah does not support on this target; rename the principal",
				ptaherr.ErrUnsupportedFeature, strings.TrimSpace(role))
		}
	}
	if facts := factsOf(sourcePlatform); facts.publicNamesARole {
		// MySQL has no PUBLIC keyword, and its role names compare by case:
		// `TO public` grants to the role public, and `TO PUBLIC` to a role
		// named PUBLIC, which publicgrantee refuses where none exists.
		return normalized, nil
	}
	trimmed := strings.TrimSpace(role)
	quoted := strings.HasPrefix(trimmed, `"`) || strings.HasPrefix(trimmed, "[")
	if (!quoted && strings.EqualFold(normalized, "PUBLIC")) || (quoted && normalized == "public") {
		return "PUBLIC", nil
	}
	return normalized, nil
}

// setGrantTarget sets the target of a grant from a statement's object type and
// name, which GRANT and REVOKE share.
func setGrantTarget(grant *schemamodel.Grant, objectType, objectName, arguments, sourcePlatform string) {
	switch kind := strings.ToUpper(objectType); {
	case kind == "DATABASE":
		// The MySQL family's GRANT ... ON *: the database the session
		// selected, which is the database the schema is applied to.
		grant.OnDatabase = true
	case kind == "SCHEMA":
		grant.OnSchema = normalizeSQLIdentifier(sourcePlatform, objectName)
	case kind == "SEQUENCE":
		grant.OnSequence = normalizeSQLTableReference(sourcePlatform, objectName)
	case routineObjectTypes[kind]:
		grant.OnRoutine = normalizeSQLTableReference(sourcePlatform, objectName)
		grant.RoutineArguments = strings.TrimSpace(arguments)
		grant.RoutineKind = kind
	default:
		grant.OnTable = normalizeSQLTableReference(sourcePlatform, objectName)
	}
}

func toGrant(node *ast.GrantPrivilegeNode, sourcePlatform string) (schemamodel.Grant, error) {
	role, err := normalizeGrantee(sourcePlatform, node.Role)
	if err != nil {
		return schemamodel.Grant{}, err
	}
	grant := schemamodel.Grant{
		Role:       role,
		Privileges: expandGrantedAll(node.Privileges, node.ObjectType, sourcePlatform),
		WithOption: node.WithOption,
		Comment:    node.Comment,
	}
	setGrantTarget(&grant, node.ObjectType, node.ObjectName, node.Arguments, sourcePlatform)
	grant.Columns = normalizeColumns(sourcePlatform, node.Columns)
	grant.Canonicalize()
	return grant, nil
}

// normalizeColumns unquotes a column list, as a column name is compared with
// the name the catalog reports.
func normalizeColumns(sourcePlatform string, columns []string) []string {
	if len(columns) == 0 {
		return nil
	}
	normalized := make([]string, 0, len(columns))
	for _, column := range columns {
		normalized = append(normalized, normalizeSQLIdentifier(sourcePlatform, column))
	}
	return normalized
}

// appendGrant records a GRANT, taking the privileges it names out of the
// revoked set first: a GRANT after a REVOKE of the same privilege leaves it
// held.
func appendGrant(database *schemamodel.Database, node *ast.GrantPrivilegeNode, sourcePlatform string) error {
	grant, err := toGrant(node, sourcePlatform)
	if err != nil {
		return err
	}
	privilegefold.Merge(database, &schemamodel.Database{Grants: []schemamodel.Grant{grant}})
	return nil
}

// appendRevoke records a REVOKE.
//
// Each privilege it names leaves every earlier grant of it to the same grantee
// on the same object and joins the revoked set. REVOKE GRANT OPTION FOR keeps
// the privilege and takes only the right to pass it on, which the model records
// on the grant ([schemamodel.Grant.GrantOptionRevoked]). The record needs a
// grant to sit on, so that form is refused when no earlier GRANT here carries
// the privilege, and the refusal asks for that GRANT. On a server with no
// statement for it, such as Oracle, the form is refused wherever it stands:
// the GRANT it follows would be kept without the option, and the option a
// grantee holds on the server would stay held while the plan reads as synced.
//
// A REVOKE ALL is kept as ALL, the absence of every privilege on the object,
// on every kind of object and for every source platform. Spelled as a list,
// it would name the privileges ALL covers on one server and miss the rest
// elsewhere: written as PostgreSQL's table list, a REVOKE ALL on MySQL takes
// SELECT and TRIGGER and leaves ALTER, DROP and INDEX held, measured on MySQL
// 8.4.13. The comparison matches it against whatever the database reports on
// the object, so the list is never needed.
func appendRevoke(database, base *schemamodel.Database, node *ast.RevokePrivilegeNode, sourcePlatform string) error {
	role, err := normalizeGrantee(sourcePlatform, node.Role)
	if err != nil {
		return err
	}
	revoked := schemamodel.Grant{Role: role, Comment: node.Comment}
	setGrantTarget(&revoked, node.ObjectType, node.ObjectName, node.Arguments, sourcePlatform)
	revoked.Columns = normalizeColumns(sourcePlatform, node.Columns)
	revoked.Canonicalize()
	target := revoked.TargetKey()
	privileges := make([]string, 0, len(node.Privileges))
	for _, privilege := range node.Privileges {
		privileges = append(privileges, strings.ToUpper(strings.TrimSpace(privilege)))
	}
	statement := "REVOKE"
	if node.GrantOptionFor {
		statement = "REVOKE GRANT OPTION FOR"
		if err := refuseGrantOptionRevoke(revoked, target, privileges, sourcePlatform); err != nil {
			return err
		}
	}
	held := grantsBeforeRevoke(database, base)
	if err := refuseColumnRevokeUnderTableGrant(held, revoked, statement, privileges); err != nil {
		return err
	}
	revokesAll := slices.Contains(privileges, allPrivileges)
	if !revokesAll && privilegefold.HeldAsAll(held.Grants, revoked.Role, revoked) {
		return fmt.Errorf(
			"REVOKE ON %s FROM %s follows a GRANT ALL on it, which this schema keeps as ALL rather than as the "+
				"privileges ALL names on a given server, so it cannot take one privilege out of it; "+
				"name the privileges in the GRANT", target, revoked.Role)
	}
	if node.GrantOptionFor {
		if err := refuseOptionKeptOnColumns(database.Grants, revoked, privileges); err != nil {
			return err
		}
		if revokesAll {
			privileges = heldPrivileges(database.Grants, revoked)
		}
		return revokeGrantOption(database, revoked, privileges)
	}
	revoked.Privileges = privileges
	privilegefold.Merge(database, &schemamodel.Database{RevokedGrants: []schemamodel.Grant{revoked}})
	return nil
}

// grantsBeforeRevoke includes earlier files in the document. Apply this
// file's edits to a copy so a REVOKE ALL here can clear an earlier GRANT ALL
// without changing the model the caller will merge into.
func grantsBeforeRevoke(database, base *schemamodel.Database) *schemamodel.Database {
	if base == nil || len(base.Grants) == 0 {
		return database
	}
	held := &schemamodel.Database{Grants: slices.Clone(base.Grants)}
	privilegefold.Merge(held, database)
	return held
}

// appendDeny records a DENY ([schemamodel.Database.DeniedGrants]), one
// privilege per entry, taking the privileges it names out of every earlier
// grant and revoke of them to the same grantee on the same object.
//
// A DENY of ALL is refused: what ALL names differs from one kind of object to
// the next, and SQL Server marks it deprecated. A DENY on columns of a
// privilege an earlier statement grants on the whole table keeps both, as the
// server does, and the read reports both.
func appendDeny(database *schemamodel.Database, node *ast.DenyPrivilegeNode, sourcePlatform string) error {
	role, err := normalizeGrantee(sourcePlatform, node.Role)
	if err != nil {
		return err
	}
	denied := schemamodel.Grant{Role: role, Comment: node.Comment}
	setGrantTarget(&denied, node.ObjectType, node.ObjectName, "", sourcePlatform)
	denied.Columns = normalizeColumns(sourcePlatform, node.Columns)
	denied.Canonicalize()
	privileges := make([]string, 0, len(node.Privileges))
	for _, privilege := range node.Privileges {
		privileges = append(privileges, strings.ToUpper(strings.TrimSpace(privilege)))
	}
	if slices.Contains(privileges, allPrivileges) {
		return fmt.Errorf("DENY ALL ON %s TO %s: ALL names different permissions on each kind of object; "+
			"name the permissions to deny", denied.TargetKey(), denied.Role)
	}
	denied.Privileges = privileges
	privilegefold.Merge(database, &schemamodel.Database{DeniedGrants: []schemamodel.Grant{denied}})
	return nil
}

// refuseGrantOptionRevoke refuses a REVOKE GRANT OPTION FOR read for a
// server that has no statement taking the grant option alone; see
// [descriptor.Dialect.GrantOptionRevokedWithPrivilege].
func refuseGrantOptionRevoke(revoked schemamodel.Grant, target string, privileges []string, sourcePlatform string) error {
	facts := factsOf(sourcePlatform)
	if !facts.grantOptionRevokedWithPrivilege {
		return nil
	}
	return fmt.Errorf(
		"%w: REVOKE GRANT OPTION FOR %s ON %s FROM %s: %s has no statement that takes the grant option and leaves "+
			"the privilege, and a REVOKE also takes the privilege from everyone %s granted it to; declare the GRANT "+
			"without WITH GRANT OPTION, and take an option the server holds by revoking the privilege and granting "+
			"it again by hand",
		ptaherr.ErrUnsupportedFeature, strings.Join(privileges, ", "), target, revoked.Role, facts.name, revoked.Role)
}

// refuseOptionKeptOnColumns refuses a REVOKE GRANT OPTION FOR on a whole table
// when an earlier GRANT in this file gives the role one of the privileges it
// names on columns of that table WITH GRANT OPTION. A revoke of ALL names every
// privilege, and a column grant of ALL carries every privilege a revoke names.
// The option is cleared on the table grants alone, so the column grant would
// keep it: a member could still grant the column privilege onward, and the
// next plan would read as synced.
//
// The servers' own statement reaches the column grants too: measured on
// PostgreSQL 18, MySQL 8.4 and SQL Server 2025, a table-level revoke takes the
// option from them. This reader cannot fold the option exactly as each server
// does, a table ALL whose members depend on the server version among the
// cases, so it refuses rather than guess, and the declaration says which grant
// loses the option.
//
// The table is matched by [mayNameOneTable], so a bare name and a qualified one
// with the same relation name count as one table.
func refuseOptionKeptOnColumns(grants []schemamodel.Grant, revoked schemamodel.Grant, privileges []string) error {
	table := strings.TrimSpace(revoked.OnTable)
	if table == "" || revoked.TargetKey() != "TABLE "+table {
		return nil
	}
	revokesAll := slices.Contains(privileges, allPrivileges)
	for _, grant := range grants {
		if grant.Role != revoked.Role || !grant.WithOption || len(grant.Columns) == 0 || !mayNameOneTable(grant.OnTable, table) {
			continue
		}
		for _, privilege := range grant.Privileges {
			if !revokesAll && privilege != allPrivileges && !slices.Contains(privileges, privilege) {
				continue
			}
			return fmt.Errorf(
				"REVOKE GRANT OPTION FOR %s ON %s FROM %s takes the option from grants on the whole table, and an "+
					"earlier GRANT %s (%s) ON %s gives it on columns, which keep it; %s%s",
				strings.Join(privileges, ", "), revoked.TargetKey(), revoked.Role,
				privilege, strings.Join(grant.Columns, ", "), grant.OnTable,
				optionKeptOnColumnsRemedy(grants, grant, privilege), qualifyBoth(table, grant.OnTable))
		}
	}
	return nil
}

// optionKeptOnColumnsRemedy is what the refusal of [refuseOptionKeptOnColumns]
// asks for. Declaring the column grant without WITH GRANT OPTION always works.
// Revoking the option on the columns works only before the table REVOKE, which
// is refused while the column grant keeps the option, and only where the role
// holds no grant of the privilege on the whole table: such a grant covers every
// column, and [refuseColumnRevokeUnderTableGrant] refuses the column revoke.
func optionKeptOnColumnsRemedy(grants []schemamodel.Grant, column schemamodel.Grant, privilege string) string {
	const plain = "declare that GRANT without WITH GRANT OPTION"
	if _, held := privilegefold.TableGrantOf(grants, column.Role, privilege, oneTableWith(column.OnTable)); held {
		return plain
	}
	return plain + ", or revoke the option on those columns before this REVOKE"
}

// mayNameOneTable reports whether two table references in one file may name
// the same table. A bare name and a qualified name with the same relation name
// may: the schema the bare one resolves to is the server's search path, which
// this reader does not know. Two qualified names are one table only when they
// are equal. A caller that refuses on a match over-refuses rather than miss
// one.
func mayNameOneTable(a, b string) bool {
	a, b = strings.TrimSpace(a), strings.TrimSpace(b)
	if a == b {
		return true
	}
	left, leftOK := tableref.Parse(a)
	right, rightOK := tableref.Parse(b)
	return leftOK && rightOK && left.Name == right.Name && (!left.Qualified || !right.Qualified)
}

// oneTableWith is [mayNameOneTable] against table, in the form
// [privilegefold.TableGrantOf] asks for.
func oneTableWith(table string) func(string) bool {
	return func(other string) bool { return mayNameOneTable(table, other) }
}

// qualifyBoth is the advice a refusal over two spellings [mayNameOneTable]
// matched adds when one is qualified and the other is not: the reader cannot
// tell whether the bare one resolves to the qualified table, and qualifying
// both says which. Spellings that name one table, or two qualified ones, need
// no advice.
func qualifyBoth(a, b string) string {
	left, leftOK := tableref.Parse(strings.TrimSpace(a))
	right, rightOK := tableref.Parse(strings.TrimSpace(b))
	if !leftOK || !rightOK || left.Qualified == right.Qualified {
		return ""
	}
	return fmt.Sprintf("; if %s and %s are different tables, qualify both", strings.TrimSpace(a), strings.TrimSpace(b))
}

// heldPrivileges is every privilege an earlier grant in this file gives
// revoked's role on revoked's object, in the order the file grants them, which
// is what REVOKE GRANT OPTION FOR ALL names. It is ALL alone when the file
// grants nothing there, so the refusal for a grant this file does not make
// names what the statement says.
func heldPrivileges(grants []schemamodel.Grant, revoked schemamodel.Grant) []string {
	var held []string
	for _, grant := range grants {
		if grant.Role != revoked.Role || !grant.SameTarget(revoked) {
			continue
		}
		for _, privilege := range grant.Privileges {
			if !slices.Contains(held, privilege) {
				held = append(held, privilege)
			}
		}
	}
	if len(held) == 0 {
		return []string{allPrivileges}
	}
	return held
}

// revokeGrantOption clears WITH GRANT OPTION from privileges an earlier GRANT
// in this file made, splitting a grant whose other privileges keep it, and
// records that the schema takes the option
// ([schemamodel.Grant.GrantOptionRevoked]). The record is what makes the
// statement reach a role the schema does not manage: a grant without the
// option alone leaves such a role's option held, and the next plan reads as
// synced while the role can still grant the privilege onward. It is kept on a
// grant made without the option too, since the statement asks the same of
// the database whatever the file granted.
func revokeGrantOption(database *schemamodel.Database, revoked schemamodel.Grant, privileges []string) error {
	role, target := revoked.Role, revoked.TargetKey()
	for _, privilege := range privileges {
		privilege = strings.ToUpper(strings.TrimSpace(privilege))
		index := slices.IndexFunc(database.Grants, func(grant schemamodel.Grant) bool {
			return grant.Role == role && grant.SameTarget(revoked) && slices.Contains(grant.Privileges, privilege)
		})
		if index < 0 {
			return fmt.Errorf(
				"REVOKE GRANT OPTION FOR %s ON %s FROM %s names a grant this schema does not make: "+
					"declare `GRANT %s ON %s TO %s;` before this REVOKE", privilege, target, role, privilege, target, role)
		}
		plain := database.Grants[index]
		plain.Privileges = []string{privilege}
		plain.WithOption = false
		plain.GrantOptionRevoked = true
		database.Grants = privilegefold.Without(database.Grants, role, revoked, privilege)
		database.Grants = append(database.Grants, plain)
	}
	return nil
}

// refuseColumnRevokeUnderTableGrant refuses a revoke on columns of a privilege
// an earlier statement grants on the whole table. The table privilege covers
// every column and a column revoke does not take it away -- measured on
// PostgreSQL 18, has_column_privilege still answers true after GRANT UPDATE ON
// t and REVOKE UPDATE (a) ON t -- so the statement would change nothing. The
// option a table grant gives covers every column the same way. statement is
// how the refusal spells the revoke, `REVOKE` or `REVOKE GRANT OPTION FOR`.
// The table is matched by [mayNameOneTable], as the grant-option refusal
// matches it.
func refuseColumnRevokeUnderTableGrant(
	database *schemamodel.Database,
	revoked schemamodel.Grant,
	statement string,
	privileges []string,
) error {
	if len(revoked.Columns) == 0 {
		return nil
	}
	for _, privilege := range privileges {
		table, held := privilegefold.TableGrantOf(database.Grants, revoked.Role, privilege, oneTableWith(revoked.OnTable))
		if !held {
			continue
		}
		granted := "a GRANT of " + privilege
		if privilege == allPrivileges {
			granted = "a GRANT"
		}
		return fmt.Errorf(
			"%s %s (%s) ON %s FROM %s follows %s on the whole table, which covers every column, "+
				"so revoking it on columns takes nothing away; grant it on the columns that keep it instead%s",
			statement, privilege, strings.Join(revoked.Columns, ", "), revoked.OnTable, revoked.Role, granted,
			qualifyBoth(revoked.OnTable, table.OnTable))
	}
	return nil
}
