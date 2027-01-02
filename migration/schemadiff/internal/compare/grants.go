package compare

import (
	"cmp"
	"slices"
	"sort"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/grantcover"
	"ptah.run/internal/membershipplan"
	"ptah.run/internal/pgprivilege"
	"ptah.run/internal/routineargs"
)

// grantObjectTypeSchema is the object type whose target is a schema rather
// than a table: on YDB, a directory.
const grantObjectTypeSchema = "SCHEMA"

// grantObjectTypeDatabase is the object type whose target is the database
// itself, YDB's database root or the MySQL family's `*`, which has no name a
// comparison could tell apart: it is the database being compared. Where the
// read names that database, it is keyed as the schema of that name; see
// [columnSequences.comparedKey].
const grantObjectTypeDatabase = "DATABASE"

// Grants compares PostgreSQL role privilege grants using the identifier rules
// its dialect name implies.
//
// Callers holding a live connection should use [GrantsWithSemantics] instead:
// on MySQL and MariaDB a schema is a database, so nothing offline can name the
// one that owns an unqualified target.
func Grants(desired *schemamodel.Database, current *catalog.Database, diff *difftypes.SchemaDiff) {
	GrantsWithSemantics(desired, current, diff, identifier.ForDialect(""))
}

// GrantsWithSemantics is [Grants] told which identifier rules the target has.
//
// The two sides do not spell a target the same way, and until they were
// normalized they could not match. A grant read from the catalog reports the
// object through [catalog.Grant.QualifiedTarget], which qualifies it with the
// schema the reader found -- `"public"."granted"`. A grant declared in Go
// annotations or HCL carries whatever the author wrote, which is normally the
// bare `granted`. Keyed raw, one grant became two: the declared one absent from
// the database and therefore GRANTed, and the database one absent from the
// declaration and therefore REVOKEd, on every run of an unchanged schema.
//
// This is [tableMemberKey]'s defect (stokaro/ptah#1232) in a comparator that
// builds its own key, and one of the instances collected in stokaro/ptah#1276.
func GrantsWithSemantics(
	desired *schemamodel.Database,
	database *catalog.Database,
	diff *difftypes.SchemaDiff,
	semantics identifier.Semantics,
) {
	GrantsWithObjects(desired, database, diff, semantics, OwnedObjects{})
}

// GrantObjects names the object a grant is on when an owner manages it, such
// as a YDB topic: the grant's object type is one the owner declares.
// *ptah.run/core/selectext.Set implements it.
type GrantObjects interface {
	GrantObject(objectType, objectName string) (objectidentity.ID, bool)
}

// OwnedObjects is what a grant comparison knows of the objects owners manage:
// how a grant names one, what the desired source says about them, and which
// ones the owners keep. The zero value names none, so every grant is on a
// common object.
type OwnedObjects struct {
	// Names reads the owner's object a grant names. Nil names none.
	Names GrantObjects
	// Desired is the desired source's own account of the owners' objects:
	// the objects it declares and the knowledge it claims about the rest.
	Desired schemaext.FeatureState
	// Effective holds the objects of the desired state the owners made of
	// the source. An object here that Desired does not declare is one an
	// owner keeps as the database holds it, such as a YDB resource pool,
	// which belongs to the whole database and which a source that leaves it
	// out does not remove. The zero value holds none.
	Effective schemaext.Objects
}

// describes reports whether the desired source makes a claim about the
// object grant is on, so that leaving the grant out of it is a removal. A
// grant on a common object is described as the object is. A grant on an
// owner's object is described when the source declares the object, or claims
// to know the object's state: it describes the object's kind there, asserts
// the object absent, or asks for its defaults. A source that does not
// describe the kind, by a `ptah:not-described` record or by claiming nothing
// about it, makes no claim about who may use such an object, and the entry
// stays as the database holds it. Neither does a source that leaves out an
// object its owner keeps whatever the source claims about the kind: the
// object stays as the database holds it, and so does the entry on it.
func (o OwnedObjects) describes(grant catalog.Grant) bool {
	if o.Names == nil {
		return true
	}
	ref, owned := o.Names.GrantObject(grant.ObjectType, grant.QualifiedTarget())
	if !owned {
		return true
	}
	if _, declared, _ := o.Desired.Objects.Get(ref); declared {
		return true
	}
	if _, kept, _ := o.Effective.Get(ref); kept {
		return false
	}
	switch o.Desired.Coverage.Lookup(schemaext.Kind(ref.Kind), ref).State {
	case schemaext.Uninspected, schemaext.Unrepresentable:
		return false
	}
	return true
}

// GrantsWithObjects is [GrantsWithSemantics] told how a grant names an
// owner's object and what the desired source says about those objects. A
// grant on an owner's object the desired source does not describe is not a
// removal (see [OwnedObjects]), as a grant in a schema it does not describe is
// not; a revoke the source writes out is still planned.
func GrantsWithObjects(
	desired *schemamodel.Database,
	database *catalog.Database,
	diff *difftypes.SchemaDiff,
	semantics identifier.Semantics,
	objects OwnedObjects,
) {
	GrantsWithOptions(desired, database, diff, semantics, GrantOptions{Objects: objects})
}

// GrantOptions are the facts about the two sides a grant comparison reads.
type GrantOptions struct {
	// Objects is what the comparison knows of the objects owners manage.
	Objects OwnedObjects
	// DesiredComplete says the desired state holds every grant on what it
	// describes; see [ptah.run/config.CompareOptions.DesiredGrantsComplete].
	DesiredComplete bool
	// DesiredRead is the grants of the read the desired state was made from;
	// see [ptah.run/config.CompareOptions.DesiredReadGrants].
	DesiredRead []catalog.Grant
	// ReplayedPatterns preserves the identity of database grants during
	// drift checks. See [ptah.run/config.CompareOptions.ReplayedGrantPatterns].
	ReplayedPatterns []catalog.Grant
	// ColumnsBySpelling compares the column of a column privilege by its
	// spelling, where the target compares column names without case
	// elsewhere; see [ptah.run/core/platform.ColumnPrivilegeIsBySpelling].
	ColumnsBySpelling bool
	// TableRevokesTakeOnlyTableGrants says a REVOKE on a table takes only a
	// grant on that table and fails where the grantee holds none there; see
	// [ptah.run/core/platform.TableRevokeTakesOnlyTableGrants].
	TableRevokesTakeOnlyTableGrants bool
	// RoutineRevokesTakeOnlyRoutineGrants says a REVOKE on a function or a
	// procedure takes only a grant on that routine and fails where the
	// grantee holds none there; see
	// [ptah.run/core/platform.RoutineRevokeTakesOnlyRoutineGrants].
	RoutineRevokesTakeOnlyRoutineGrants bool
	// AllPrivileges is what the privilege keyword ALL grants on each object
	// kind of the target; see [ptah.run/core/platform/descriptor.AllPrivileges].
	// The zero value takes the PostgreSQL lists.
	AllPrivileges descriptor.AllPrivileges
	// Memberships is what the plan does with role memberships, which decides
	// the roles whose grants keep a privilege a revoke on a table names; see
	// [ptah.run/internal/membershipplan.Read]. The zero value plans none.
	Memberships membershipplan.Declared
	// RoutineNamesFold says the target compares a routine name without case,
	// so a grant on a routine names it as the database spells it; see
	// [ptah.run/core/platform/descriptor.Comparison.RoutineNamesFold].
	RoutineNamesFold bool
	// RoutineKindsApart says the target holds a function and a procedure
	// under one name as two routines, as the MySQL family does, so a grant on
	// one is not a grant on the other; see
	// [ptah.run/core/platform/descriptor.StatementGrammar.RoutineGrantsByName].
	// Otherwise FUNCTION, PROCEDURE and ROUTINE name the same routine, as on
	// PostgreSQL, where the kinds share one namespace.
	RoutineKindsApart bool
}

// GrantsWithOptions is [GrantsWithObjects] told what the two sides are.
func GrantsWithOptions(
	desired *schemamodel.Database,
	database *catalog.Database,
	diff *difftypes.SchemaDiff,
	semantics identifier.Semantics,
	options GrantOptions,
) {
	objects := options.Objects
	if options.RoutineNamesFold {
		desired = routineGrantsSpelledAsRead(desired, database, semantics)
	}
	lists := newAllPrivilegeLists(options.AllPrivileges, database, semantics)
	// target is how the server compares names. A declared revoke is matched by
	// it, because it asserts the privilege absent under every spelling the
	// server takes for the column.
	target := semantics
	var respellings map[grantIdentity]difftypes.GrantRef
	if options.ColumnsBySpelling {
		// Within this comparison the column rule decides only how the column
		// of a column privilege compares: tables and schemas have rules of
		// their own. On MySQL a privilege a role gives on `Name` serves no
		// statement that spells it `name`, so the two are two privileges.
		semantics.ColumnNames = identifier.ComparisonExact
		respellings = make(map[grantIdentity]difftypes.GrantRef)
	}
	diff.ConnectedRole = database.ConnectedRole
	diff.ConnectedRoleSuperuser = database.ConnectedRoleSuperuser
	diff.RolesNotInherited = slices.Clone(database.RolesNotInherited)
	sequences := newColumnSequences(desired, database, semantics)
	sequences.routineKindsApart = options.RoutineKindsApart
	patterns := storedGrantPatterns(options.ReplayedPatterns)
	generatedGrantMap := make(map[grantIdentity]difftypes.GrantRef)
	generatedGrantRoles := make(map[string]bool)
	for _, grant := range desired.Grants {
		generatedGrantRoles[roleKey(grant.Role, semantics)] = true
		for _, ref := range grantRefsFromGenerated(grant) {
			key := sequences.desiredKey(newGrantIdentity(ref, semantics))
			ref.DatabasePattern = patterns.take(ref)
			key.databasePattern = ref.DatabasePattern
			generatedGrantMap[key] = ref
			if respellings != nil && ref.Column != "" {
				respellings[sequences.desiredKey(newGrantIdentity(ref, target))] = ref
			}
		}
	}
	// A revoked grant is asserted absent whoever holds it, so it reaches a
	// grantee the removal map below never looks at: PUBLIC, and a role the
	// schema does not manage. On MySQL a revoke of SELECT (name) takes SELECT
	// (Name) too: a member of the role reads the column spelled `Name` while
	// the privilege stands.
	revokedGrants := revokedGrantIdentities(desired, sequences, target)
	revokedOptions := revokedGrantOptionIdentities(desired, sequences, semantics)

	managedRoles := make(map[string]bool)
	for _, role := range desired.Roles {
		managedRoles[roleKey(role.Name, semantics)] = true
	}

	removable := func(ref difftypes.GrantRef) bool { return managedRoles[roleKey(ref.Role, semantics)] }
	if options.DesiredComplete {
		removable = func(ref difftypes.GrantRef) bool {
			return managedRoles[roleKey(ref.Role, semantics)] || !publicExecuteByDefault(ref)
		}
	}

	read := grantRead{
		database: database, sequences: sequences, semantics: semantics, target: target,
		managedRoles: managedRoles, generatedRoles: generatedGrantRoles,
		revoked: revokedGrants, respellings: respellings, removable: removable, complete: options.DesiredComplete,
		coverage: removalCoverage(desired, semantics), objects: objects, lists: lists,
	}
	databaseGrantMapForAdditions, databaseGrantMapForRemovals := read.maps()

	planGrantAdditions(generatedGrantMap, databaseGrantMapForAdditions, managedRoles,
		takenOptions{revoked: revokedGrants, options: revokedOptions, described: read.coverage.Desired}, lists, diff)
	diff.GrantsAdded = append(diff.GrantsAdded, ownerPrivilegesToGrantBack(options.DesiredRead, database, sequences, semantics)...)
	if options.DesiredRead == nil {
		diff.UnmanagedOwnerPrivileges = unmanagedOwnerPrivileges(desired, database, generatedGrantMap, revokedGrants, lists, sequences, semantics)
	}
	sequences.nameAsDatabase(diff.GrantsAdded, semantics)
	sequences.nameAsDatabase(diff.GrantOptionsAdded, semantics)
	for key, ref := range databaseGrantMapForRemovals {
		if !lists.declared(key, generatedGrantMap) {
			diff.GrantsRemoved = append(diff.GrantsRemoved, ref)
		}
	}
	revokeUnmatchedDeclarations(desired, database, databaseGrantMapForRemovals, lists, sequences,
		createdGrants{
			tablesTakeOnlyTableGrants:     options.TableRevokesTakeOnlyTableGrants,
			routinesTakeOnlyRoutineGrants: options.RoutineRevokesTakeOnlyRoutineGrants,
			desired:                       desired,
			database:                      database,
			all:                           lists.target,
			memberships:                   options.Memberships,
			semantics:                     target,
		},
		diff, semantics)
	read.planDenies(desired, diff)
	read.grantsDeniesTake(generatedGrantMap, databaseGrantMapForAdditions, diff)
	read.replacedRows(diff)

	nameGrantDatabases(database, diff)
	sortGrantRefs(diff.GrantsAdded)
	sortGrantRefs(diff.GrantsRemoved)
	sortGrantRefs(diff.GrantOptionsAdded)
	sortGrantRefs(diff.GrantOptionsRevoked)
	sortGrantRefs(diff.DeniesAdded)
	sortGrantRefs(diff.DeniesRemoved)
	sortGrantRefs(diff.GrantsDeniesTake)
	sortGrantRefs(diff.GrantsReplaced)
	sortGrantRefs(diff.DeniesReplaced)
	sortGrantRefs(diff.UnmanagedDenies)
}

// A role can hold the same privilege on a pattern and on an escaped
// version of the same name. The model describes both with identical
// names. Match a stored pattern at most once, after scope selection.
type grantPatternKey struct {
	role, database, privilege string
	option                    bool
}

type grantPatterns map[grantPatternKey]struct{}

func storedGrantPatterns(grants []catalog.Grant) grantPatterns {
	patterns := make(grantPatterns, len(grants))
	for _, grant := range grants {
		patterns[grantPatternKey{grant.Role, grant.ObjectName, grant.Privilege, grant.WithOption}] = struct{}{}
	}
	return patterns
}

func (p grantPatterns) take(ref difftypes.GrantRef) string {
	if len(p) == 0 || ref.ObjectType != grantObjectTypeSchema {
		return ""
	}
	key := grantPatternKey{ref.Role, ref.ObjectName, ref.Privilege, ref.WithOption}
	if _, found := p[key]; !found {
		return ""
	}
	delete(p, key)
	return ref.ObjectName
}

func nameGrantDatabases(database *catalog.Database, diff *difftypes.SchemaDiff) {
	// ON * stores the selected name as a pattern. Name the database
	// explicitly to grant or revoke a literal. A portable revoke of
	// that exact pattern must keep ON * to match the row at replay.
	for _, refs := range [][]difftypes.GrantRef{diff.GrantsAdded, diff.GrantsRemoved, diff.GrantOptionsAdded, diff.GrantOptionsRevoked} {
		for i := range refs {
			ref := &refs[i]
			if ref.ObjectType == grantObjectTypeDatabase && ref.ObjectName == "" && ref.DatabasePattern == "" && strings.ContainsAny(database.GrantDatabase, `_%\`) {
				ref.ObjectName = database.GrantDatabase
			}
			if database.LiteralGrantDatabases && (ref.ObjectType == grantObjectTypeDatabase || ref.ObjectType == grantObjectTypeSchema) {
				ref.DatabasePattern = ref.ObjectName
			}
		}
	}
}

// planDenies compares the privileges desired denies
// ([schemamodel.Database.DeniedGrants]) with the DENY rows of the database
// ([catalog.Grant.Denied]).
//
// A DENY the database lacks is planned for any grantee, as a declared revoke
// is: a DENY is a statement of its own, and a role the schema does not create
// is withheld the privilege as much as one it does. A grant the database holds
// of a privilege the schema denies is left to the grant comparison, which
// plans its removal from a role the schema manages; on SQL Server the DENY
// takes the place of the grant of another role.
//
// A DENY the database holds and the desired state does not declare is taken
// away only where the desired state holds every grant
// ([GrantOptions.DesiredComplete]), as a read of another database does, and
// then on the rule that removes a grant: from a role the schema manages, on an
// object the desired state describes. A SQL schema file can declare a DENY,
// and a Go annotation, a YAML document or an HCL document cannot, so a removal
// planned from a schema that leaves one out would give a role what an
// administrator denied it. The DENY stays, and access stays as narrow as it
// is. A DENY that stays on what the desired state describes is reported
// ([difftypes.SchemaDiff.UnmanagedDenies]), so a schema that drops a DENY it
// declared sees why the plan leaves it.
func (read grantRead) planDenies(desired *schemamodel.Database, diff *difftypes.SchemaDiff) {
	declared := make(map[grantIdentity]difftypes.GrantRef)
	for _, denied := range desired.DeniedGrants {
		for _, ref := range grantRefsFromGenerated(denied) {
			ref.WithOption = false
			declared[read.sequences.desiredKey(newGrantIdentity(ref, read.semantics))] = ref
		}
	}
	held := make(map[grantIdentity]bool)
	for _, grant := range read.database.Grants {
		if !grant.Denied || grant.Privilege == "" {
			continue
		}
		ref := grantRefFromDatabase(grant)
		key := read.sequences.databaseKey(newGrantIdentity(ref, read.semantics))
		if held[key] {
			continue
		}
		held[key] = true
		if _, wanted := declared[key]; wanted {
			diff.Matched.Denies++
			continue
		}
		described := grantRemovalPlanned(read.coverage, grant) && read.objects.describes(grant)
		switch {
		case read.complete && read.removable(ref) && described:
			diff.DeniesRemoved = append(diff.DeniesRemoved, ref)
		case described:
			diff.UnmanagedDenies = append(diff.UnmanagedDenies, ref)
		}
	}
	for key, ref := range declared {
		if !held[key] {
			diff.DeniesAdded = append(diff.DeniesAdded, ref)
		}
	}
}

// grantsDeniesTake fills [difftypes.SchemaDiff.GrantsDeniesTake]: each
// column grant declared holds and database holds of a permission a DENY the
// diff adds takes on the whole object, as declared. A DENY on an object takes
// the grants of its permission on the object's columns, and a column grant
// written after it keeps both rows, measured on SQL Server 2025.
//
// Only a declared grant comes back. The read reports a grant on a whole
// table as a grant on each column that has no row of its own where a column
// row of the permission sits under it, and a grantee the schema does not
// manage keeps every grant the comparison leaves alone. Granted again from
// the read, a DENY on the table to such a grantee gives every column back,
// and a member reads the table the schema denies.
func (read grantRead) grantsDeniesTake(declared, held map[grantIdentity]difftypes.GrantRef, diff *difftypes.SchemaDiff) {
	onObjects := make(map[grantIdentity]bool)
	for _, denied := range diff.DeniesAdded {
		if denied.Column == "" {
			onObjects[read.sequences.desiredKey(newGrantIdentity(denied, read.semantics)).onWholeObject()] = true
		}
	}
	if len(onObjects) == 0 {
		return
	}
	for key, ref := range declared {
		if key.column == "" || !onObjects[key.onWholeObject()] {
			continue
		}
		if _, exists := held[key]; exists {
			diff.GrantsDeniesTake = append(diff.GrantsDeniesTake, ref)
		}
	}
}

// replacedRows fills [difftypes.SchemaDiff.GrantsReplaced] and
// [difftypes.SchemaDiff.DeniesReplaced]: the rows of the database that a
// statement the diff plans takes the place of, so that a reversal can give
// them back. Only a SQL Server read holds a DENY row, and only a SQL Server
// schema declares one, so on every other target both stay empty.
//
// The server keeps one row for a permission of one grantee on one securable
// from one grantor. Measured on SQL Server 2025:
//
//   - `DENY SELECT ON t TO r` takes the place of `GRANT SELECT ON t TO r`,
//     with or without the grant option, and `GRANT SELECT ON t TO r` takes the
//     place of the DENY; the same holds on a column and on a schema;
//   - `DENY SELECT ON t` also takes the DENY rows of SELECT on t's columns;
//   - a statement run by sysadmin, by a member of db_owner, or by a principal
//     holding CONTROL on the securable or on its schema records the owner of
//     the securable as its grantor: dbo for a table in dbo, the owner of the
//     schema for a table in a schema another principal owns, and the owner of
//     a procedure, a function or a table given to another principal;
//   - a grant another principal gave, from its own grant option, is a row of
//     its own, and the DENY leaves it in place.
//
// So a row the securable's owner gave is the one a statement of the plan
// takes the place of. The read names the owner of each row's securable
// ([catalog.Grant.ObjectOwner]). The reversal runs its GRANT and DENY as a
// principal that can run a DENY, which needs CONTROL, so the server records
// the owner as the grantor again. A row another grantor gave stays through
// both, and the reversal leaves it alone. That includes a grant the connected
// principal gave from its own grant option: a DENY it runs with CONTROL does
// not take that row.
//
// A row the diff takes away itself is left out: the reversal gives it back
// from GrantsRemoved or DeniesRemoved. So are the grants a DENY on a whole
// object takes on the object's columns: a reversal that takes the DENY away
// grants the column grants of the read again on its own.
func (read grantRead) replacedRows(diff *difftypes.SchemaDiff) {
	statements := read.replacingStatements(diff)
	if len(statements.denied) == 0 && len(statements.granted) == 0 {
		return
	}
	for _, grant := range read.database.Grants {
		// The names compare as the read spells them, as every principal name
		// does here: a padded grantor is another principal.
		if !replaceableRow(grant) || grant.GrantedBy == "" || grant.GrantedBy != grant.ObjectOwner {
			continue
		}
		ref := grantRefFromDatabase(grant)
		key := read.sequences.databaseKey(newGrantIdentity(ref, read.semantics))
		switch {
		case grant.Denied && statements.replaceDeny(key):
			diff.DeniesReplaced = append(diff.DeniesReplaced, ref)
		case !grant.Denied && statements.replaceGrant(key):
			diff.GrantsReplaced = append(diff.GrantsReplaced, ref)
		}
	}
}

// replaceableRow reports whether grant is a row a statement can take the
// place of: a grant or a DENY of a named permission that a statement wrote,
// rather than a partial revoke, an implicit privilege or what an owner holds
// by default.
func replaceableRow(grant catalog.Grant) bool {
	return grant.Privilege != "" && !grant.Implicit && (!grant.IsPartialRevoke || grant.Denied) && !grant.OwnerDefault()
}

// replacingStatements is what a diff writes and takes away, keyed as the
// database's rows are: the DENY and the grants it adds, with a grant of ALL
// standing for each privilege it names, and the grants and DENY rows it
// removes.
type replacingStatements struct {
	denied, granted, revoked, undenied map[grantIdentity]bool
}

// replacingStatements reads the statements of diff.
func (read grantRead) replacingStatements(diff *difftypes.SchemaDiff) replacingStatements {
	declaredKey := func(ref difftypes.GrantRef) grantIdentity {
		return read.sequences.desiredKey(newGrantIdentity(ref, read.semantics))
	}
	heldKeys := func(refs []difftypes.GrantRef) map[grantIdentity]bool {
		keys := make(map[grantIdentity]bool, len(refs))
		for _, ref := range refs {
			keys[read.sequences.databaseKey(newGrantIdentity(ref, read.semantics))] = true
		}
		return keys
	}
	statements := replacingStatements{
		denied:   make(map[grantIdentity]bool, len(diff.DeniesAdded)),
		granted:  make(map[grantIdentity]bool, len(diff.GrantsAdded)),
		revoked:  heldKeys(diff.GrantsRemoved),
		undenied: heldKeys(diff.DeniesRemoved),
	}
	for _, ref := range diff.DeniesAdded {
		statements.denied[declaredKey(ref)] = true
	}
	for _, ref := range diff.GrantsAdded {
		key := declaredKey(ref)
		statements.granted[key] = true
		if key.privilege == allPrivilege {
			for _, privilege := range read.lists.all(read.lists.kind(key)) {
				statements.granted[key.withPrivilege(privilege)] = true
			}
		}
	}
	return statements
}

// replaceDeny reports whether a DENY row the database holds under key is
// replaced: by a grant of the same permission on the same securable, or, on a
// column, by a DENY on the whole object. A DENY the diff takes away is not.
func (s replacingStatements) replaceDeny(key grantIdentity) bool {
	return !s.undenied[key] && (s.granted[key] || (key.column != "" && s.denied[key.onWholeObject()]))
}

// replaceGrant reports whether a grant row the database holds under key is
// replaced by a DENY of the same permission on the same securable. A grant
// the diff revokes is not.
func (s replacingStatements) replaceGrant(key grantIdentity) bool {
	return !s.revoked[key] && s.denied[key]
}

type grantRead struct {
	database  *catalog.Database
	sequences columnSequences
	semantics identifier.Semantics
	// target is how the server compares names, which revoked and respellings
	// are keyed by.
	target         identifier.Semantics
	managedRoles   map[string]bool
	generatedRoles map[string]bool
	revoked        revokedIdentities
	// respellings is the declared column privileges, keyed as the server
	// compares the column, on a target where a column privilege serves only
	// its own spelling; see [GrantOptions.ColumnsBySpelling].
	respellings map[grantIdentity]difftypes.GrantRef
	removable   func(difftypes.GrantRef) bool
	// complete is [GrantOptions.DesiredComplete].
	complete bool
	coverage Coverage
	objects  OwnedObjects
	lists    allPrivilegeLists
}

func (read grantRead) maps() (additions, removals map[grantIdentity]difftypes.GrantRef) {
	additions = make(map[grantIdentity]difftypes.GrantRef)
	removals = make(map[grantIdentity]difftypes.GrantRef)
	for _, grant := range read.database.Grants {
		if grant.Privilege == "" {
			// An implicit routine-owner row with no privilege records that
			// its ACL was inspected after the owner revoked EXECUTE.
			continue
		}
		if grant.IsPartialRevoke {
			// Not a grant. The row SUBTRACTS a privilege from a broader one --
			// ClickHouse's partial revoke, SQL Server's DENY -- and entering it
			// in either map states the opposite of what it says. In the removal
			// map it becomes a REVOKE of a privilege the role already does not
			// hold; in the addition map it makes a declaration asking for that
			// privilege look satisfied. [dbschematogo.convertGrants] skips it
			// for the same reason and spells the reasoning out.
			//
			// The row is left in place on the server. Ptah's grant model has no
			// shape for "this privilege except there", so a declaration that
			// asks for a denied privilege still plans the GRANT, and on a
			// target where the exception wins that plan does not change what
			// the role can do (stokaro/ptah#1698).
			continue
		}
		if grant.Wildcard {
			// The row's name is a prefix, not an object. A REVOKE on that
			// name leaves the wildcard grant and adds an exception to it.
			continue
		}
		ref := grantRefFromDatabase(grant)
		key := read.sequences.databaseKey(newGrantIdentity(ref, read.semantics))
		targetKey := read.sequences.databaseKey(newGrantIdentity(ref, read.target))
		key.databasePattern = ref.DatabasePattern
		if read.managedRoles[key.role] || read.generatedRoles[key.role] {
			previous, exists := additions[key]
			if !exists || (ref.WithOption && !previous.WithOption) ||
				(ref.WithOption == previous.WithOption && preferForeignGrantor(previous, ref, read.database.ConnectedRole, read.database.ConnectedRoleSuperuser)) {
				additions[key] = ref
			}
		}
		if read.removes(grant, ref, targetKey) {
			previous, exists := removals[key]
			if !exists || preferForeignGrantor(previous, ref, read.database.ConnectedRole, read.database.ConnectedRoleSuperuser) {
				removals[key] = ref
			}
		}
	}
	return additions, removals
}

// removes reports whether the comparison removes the privilege a catalog
// row grants, read as ref and keyed as the server compares names.
//
// A revoke of a table privilege takes it off every column too, as
// PostgreSQL does, so it reaches the column rows. A column the schema
// grants the privilege on is kept: [GrantsWithOptions] plans no removal of a
// declared grant.
//
// An implicit row is a privilege the object holds by default, which a
// declaration that leaves it out does not ask to take away; only a
// revoke does. A CockroachDB routine's owner is one: it keeps EXECUTE
// through REVOKE ALL, so revoking it from a managed owner the
// declaration did not name would be planned again on every run.
//
// A grant on an object in a schema the desired state does not
// describe, or on that schema, is left alone for the same reason the
// object is, and so is a grant on an owner's object the desired
// source does not describe. A revoke the desired state writes out is
// still planned.
//
// A column privilege the declaration grants the same grantee under
// another spelling is removed whoever holds it: it is the declared
// privilege spelled the way no statement of the declaration uses, and
// left beside the declared one it gives the catalog both spellings of
// one column, which a later plan on the table is refused for.
//
// A login's privilege ([catalog.Grant.Login]) is removed only by a revoke
// the desired state writes out. No description declares a login, so a
// database the desired state was read from lacks its grants whatever the
// login holds there. A privilege on an object of a kind no read describes
// ([catalog.Grant.UndescribedObject]) is removed the same way, for the same
// reason: the desired state cannot declare the object, so leaving the grant
// out says nothing about it.
func (read grantRead) removes(grant catalog.Grant, ref difftypes.GrantRef, targetKey grantIdentity) bool {
	if read.removable(ref) && !grant.Implicit && !grant.Login && !grant.UndescribedObject &&
		grantRemovalPlanned(read.coverage, grant) && read.objects.describes(grant) {
		return true
	}
	if read.revoked.covers(targetKey) {
		return true
	}
	return ref.Column != "" && grantRemovalPlanned(read.coverage, grant) && read.lists.declared(targetKey, read.respellings)
}

// publicExecuteByDefault reports whether the grant ref is PUBLIC's EXECUTE on a
// routine, which the other side of a comparison of two server reads may hold
// without a row saying so, so that its absence there is no difference.
//
// PostgreSQL stores no ACL until a routine's first GRANT or REVOKE, and the first
// one writes out the defaults: PUBLIC's EXECUTE reads as a plain row on one side
// and as an implicit one on the other. Revoking it to match would take away what
// the other side holds. A read of a routine whose PUBLIC EXECUTE was revoked
// declares the revoke, which still reaches this grant.
func publicExecuteByDefault(ref difftypes.GrantRef) bool {
	return ref.Role == "PUBLIC" && grantRoutineKinds[ref.ObjectType]
}

// ownerPrivilegesToGrantBack plans a privilege the database's owner of an object
// revoked from itself and the same role still holds on the same object on the
// other side, which desiredRead reports when that side is a server read.
//
// The privilege has to be one the other side's owner holds, rather than one it
// does not revoke. Ptah describes no ownership, so another role owning the object
// there says nothing about this role, and PostgreSQL 16 has no MAINTAIN for a
// PostgreSQL 17 owner to get back.
func ownerPrivilegesToGrantBack(
	desiredRead []catalog.Grant,
	database *catalog.Database,
	sequences columnSequences,
	semantics identifier.Semantics,
) []difftypes.GrantRef {
	held := make(map[grantIdentity]bool, len(desiredRead))
	for _, grant := range desiredRead {
		if grant.OwnerDefault() {
			held[sequences.databaseKey(newGrantIdentity(grantRefFromDatabase(grant), semantics))] = true
		}
	}
	var refs []difftypes.GrantRef
	for _, grant := range database.Grants {
		if !grant.OwnerRevoked() {
			continue
		}
		ref := grantRefFromDatabase(grant)
		if held[sequences.databaseKey(newGrantIdentity(ref, semantics))] {
			refs = append(refs, ref)
		}
	}
	return refs
}

// unmanagedOwnerPrivileges reports, against a desired state that is not a
// server read, each declared table, view, sequence or routine whose owner revoked from
// itself a privilege the object type gives its owner by default, where the
// desired state neither grants that privilege to the owner nor revokes it.
// The desired state does not manage such a privilege, so nothing is planned
// for it: an absent declaration leaves a privilege alone rather than granting
// it, and restoring what PostgreSQL gives a new object's owner would overwrite
// a revoke somebody made on purpose. The report says what the owner lacks, so
// an owner refused its own table does not read as converged without a word
// (stokaro/ptah#5765). A privilege the desired state does name is a change
// the plan carries and is not reported here.
func unmanagedOwnerPrivileges(
	desired *schemamodel.Database,
	database *catalog.Database,
	declared map[grantIdentity]difftypes.GrantRef,
	revoked revokedIdentities,
	lists allPrivilegeLists,
	sequences columnSequences,
	semantics identifier.Semantics,
) []difftypes.OwnerPrivilegeDeviation {
	type object struct{ objectType, name, owner string }
	var order []object
	missing := make(map[object][]string)
	for _, grant := range database.Grants {
		if !grant.OwnerRevoked() {
			continue
		}
		ref := grantRefFromDatabase(grant)
		key := sequences.databaseKey(newGrantIdentity(ref, semantics))
		if lists.declared(key, declared) || revoked.covers(key) || !declaresGrantObject(desired, ref, semantics) {
			continue
		}
		at := object{objectType: strings.ToUpper(ref.ObjectType), name: ref.ObjectName, owner: ref.Role}
		if _, seen := missing[at]; !seen {
			order = append(order, at)
		}
		missing[at] = append(missing[at], strings.ToUpper(ref.Privilege))
	}
	deviations := make([]difftypes.OwnerPrivilegeDeviation, 0, len(order))
	for _, at := range order {
		privileges := missing[at]
		slices.Sort(privileges)
		deviations = append(deviations, difftypes.OwnerPrivilegeDeviation{ObjectType: at.objectType, Object: at.name, Owner: at.owner,
			Missing: slices.Compact(privileges)})
	}
	slices.SortFunc(deviations, func(a, b difftypes.OwnerPrivilegeDeviation) int {
		return cmp.Or(cmp.Compare(a.Object, b.Object), cmp.Compare(a.ObjectType, b.ObjectType), cmp.Compare(a.Owner, b.Owner))
	})
	return deviations
}

// declaresGrantObject reports whether desired declares the table, view,
// sequence or routine ref is on. PostgreSQL names a view's privileges as a table's.
func declaresGrantObject(desired *schemamodel.Database, ref difftypes.GrantRef, semantics identifier.Semantics) bool {
	target := newQualifiedTableIdentity(ref.ObjectName, semantics)
	named := func(name string) bool { return newQualifiedTableIdentity(name, semantics) == target }
	switch strings.ToUpper(strings.TrimSpace(ref.ObjectType)) {
	case "TABLE":
		return slices.ContainsFunc(desired.Tables, func(table schemamodel.Table) bool { return named(table.QualifiedName()) }) ||
			slices.ContainsFunc(desired.Views, func(view schemamodel.View) bool { return named(view.Name) })
	case "SEQUENCE":
		return slices.ContainsFunc(desired.Sequences, func(sequence schemamodel.Sequence) bool { return named(sequence.QualifiedName()) })
	case "FUNCTION", "PROCEDURE", "ROUTINE":
		arguments := routineargs.InputTypes(ref.Arguments)
		return slices.ContainsFunc(desired.Functions, func(function schemamodel.Function) bool {
			return named(function.Name) && routineargs.InputTypes(function.Parameters) == arguments &&
				(strings.EqualFold(ref.ObjectType, "ROUTINE") || function.IsProcedure() == strings.EqualFold(ref.ObjectType, "PROCEDURE"))
		})
	default:
		return false
	}
}

// planGrantAdditions plans each declared grant the database does not hold,
// and the grant options a declaration and the database disagree on. An option
// the database has and the declaration lacks is taken back from a role the
// schema manages, and from any role the schema revokes the privilege from: a
// revoke of ALL beside a grant of one privilege says the role keeps that
// privilege and nothing else, the option included. Without the revoke the
// option stays on an unmanaged role: a REVOKE ALL followed by a GRANT SELECT
// leaves SELECT grantable, the next plan reads as synced, and a member grants
// SELECT onward. A declared grant the database holds is a pair, whether or
// not its option differs.
func planGrantAdditions(
	declared, database map[grantIdentity]difftypes.GrantRef,
	managedRoles map[string]bool,
	taken takenOptions,
	lists allPrivilegeLists,
	diff *difftypes.SchemaDiff,
) {
	for key, ref := range declared {
		held, exists := lists.held(key, database)
		if !exists {
			diff.GrantsAdded = append(diff.GrantsAdded, ref)
			continue
		}
		diff.Matched.Grants++
		if ref.WithOption && slices.ContainsFunc(held, func(held difftypes.GrantRef) bool { return !held.WithOption }) {
			diff.GrantOptionsAdded = append(diff.GrantOptionsAdded, ref)
		}
		implicit := managedRoles[key.role] && taken.described.Describes(coverage.Grant, ref.Role)
		if ref.WithOption || (!implicit && !taken.covers(key)) {
			continue
		}
		for _, databaseRef := range lists.optionRows(key, held, database) {
			if databaseRef.WithOption {
				diff.GrantOptionsRevoked = append(diff.GrantOptionsRevoked, databaseRef)
			}
		}
	}
}

// optionRows is the rows whose grant option a declaration of key without the
// option takes: held, and for ALL also the row of each privilege ALL grants on
// the newest release that [allPrivilegeLists.held] does not require. ALL held
// without the option means every privilege it grants is held so, and the
// privileges held does not require are still granted by it where the server
// has them: on PostgreSQL 17, MAINTAIN. Without them a REVOKE GRANT OPTION FOR
// ALL leaves MAINTAIN grantable, and the next plan reads as synced.
func (al allPrivilegeLists) optionRows(
	key grantIdentity,
	held []difftypes.GrantRef,
	database map[grantIdentity]difftypes.GrantRef,
) []difftypes.GrantRef {
	if key.privilege != allPrivilege {
		return held
	}
	rows := slices.Clone(held)
	for _, privilege := range al.all(al.kind(key)) {
		ref, exists := database[key.withPrivilege(privilege)]
		if exists && !slices.ContainsFunc(rows, func(row difftypes.GrantRef) bool { return row.Privilege == privilege }) {
			rows = append(rows, ref)
		}
	}
	return rows
}

// allPrivilege is the keyword that names every privilege of an object kind.
const allPrivilege = "ALL"

// withPrivilege is key naming another privilege on the same object.
func (key grantIdentity) withPrivilege(privilege string) grantIdentity {
	key.privilege = privilege
	return key
}

// allPrivilegeLists says what the privilege keyword ALL grants on each object
// kind of the target: the target's own lists, or the PostgreSQL lists where it
// states none. A held ALL, a declared ALL and a revoke written as ALL read the
// one answer, so the plan that grants ALL is the plan the next run reads as
// held.
type allPrivilegeLists struct {
	target descriptor.AllPrivileges
	// routines is the kind whose list ALL takes on each routine the catalog
	// reads, keyed as a grant on a table names it. It is empty unless the
	// target grants on a routine by its name; see
	// [descriptor.AllPrivileges.RoutinesByName].
	routines map[tableIdentity]string
}

// newAllPrivilegeLists reads the target's lists and, on a target that grants
// on a routine by its name, what each routine database holds is.
//
// The kind is read from the catalog rather than from the declarations,
// because the lists are compared with rows of the catalog: what the role
// holds on the object that is there, which ALL granted according to what that
// object is. A first apply has no rows on a routine it creates, so it plans
// the declared ALL whichever list is read. A function the read reports as
// returning a table, [catalog.Function.ReturnsTable], is left out, since a
// grant on it takes the TABLE list. The return type is not consulted: Oracle
// reports `table` as the return type of a function returning a nested-table
// collection, and ALL grants on that function what it grants on any other.
func newAllPrivilegeLists(target descriptor.AllPrivileges, database *catalog.Database, semantics identifier.Semantics) allPrivilegeLists {
	lists := allPrivilegeLists{target: target}
	if !target.RoutinesByName {
		return lists
	}
	lists.routines = make(map[tableIdentity]string)
	for _, function := range database.Functions {
		kind := "FUNCTION"
		switch {
		case strings.EqualFold(strings.TrimSpace(function.Kind), schemamodel.FunctionKindProcedure):
			kind = "PROCEDURE"
		case function.ReturnsTable:
			continue
		}
		lists.routines[newQualifiedTableIdentity(function.QualifiedName(), semantics)] = kind
	}
	return lists
}

// kind is the object kind whose list ALL takes under key: the routine's kind
// where key names a routine the catalog reads, and the kind key names
// otherwise. Without it a declared ALL on a SQL Server procedure is compared
// with the table's list, which has no EXECUTE: it is never held, and a role
// the schema manages has EXECUTE revoked on every run.
//
// A name the routines hold is a routine's and nothing else's, because SQL
// Server and Oracle keep tables, views, sequences and routines in one
// namespace per schema. A grant on a routine of a target that keeps the kinds
// apart takes the list of its kind, as the MySQL family lists one per kind.
func (al allPrivilegeLists) kind(key grantIdentity) string {
	if kind, found := al.routines[key.object]; found {
		return kind
	}
	if key.routineKind != "" {
		return key.routineKind
	}
	return key.objectType
}

// all returns every privilege ALL grants on objectType on the newest release.
func (al allPrivilegeLists) all(objectType string) []string {
	if len(al.target.Kinds) == 0 {
		return pgprivilege.All(objectType)
	}
	return al.target.All(objectType)
}

// required returns the privileges ALL grants on every object of objectType on
// every supported release.
func (al allPrivilegeLists) required(objectType string) []string {
	if len(al.target.Kinds) == 0 {
		return pgprivilege.Portable(objectType)
	}
	return al.target.Required(objectType)
}

// held answers whether the database holds the privilege key names, and with
// which rows.
//
// A privilege other than ALL is held when its own row is there. ALL is held
// when a row says ALL -- a file compared with a file carries the keyword as it
// was written -- or when the database reports every privilege ALL grants on the
// object kind, one row each, which is how a catalog read reports GRANT ALL.
// Without this a declared ALL matches no row and is planned again on every
// run. The list is the target's: written as PostgreSQL's table list, it asks
// MySQL 8.4.13 for TRUNCATE, which MySQL has no privilege for, and SQL Server
// 2025 for TRUNCATE and TRIGGER, which its ALL does not grant.
//
// The rows asked for are the required ones. On a PostgreSQL table MAINTAIN,
// which PostgreSQL 17 added, is not required. The catalog read carries no
// server version, so a comparison cannot tell a PostgreSQL 16 server, which
// has no MAINTAIN to report, from a PostgreSQL 17 one where MAINTAIN was
// revoked on its own. Requiring it would plan GRANT ALL on every run against
// every PostgreSQL 16 server; not requiring it misses that one revoke. An
// Oracle table read the same way leaves out ALTER, which ALL does not grant on
// a view, and MERGE VIEW, which it grants on nothing else, since the read
// reports a view as TABLE.
func (al allPrivilegeLists) held(key grantIdentity, database map[grantIdentity]difftypes.GrantRef) ([]difftypes.GrantRef, bool) {
	if ref, exists := database[key]; exists {
		return []difftypes.GrantRef{ref}, true
	}
	if key.privilege != allPrivilege {
		return nil, false
	}
	required := al.required(al.kind(key))
	if len(required) == 0 {
		return nil, false
	}
	held := make([]difftypes.GrantRef, 0, len(required))
	for _, privilege := range required {
		ref, exists := database[key.withPrivilege(privilege)]
		if !exists {
			return nil, false
		}
		held = append(held, ref)
	}
	return held, true
}

// declared answers whether the desired schema grants the privilege key names:
// by its own name, or by an ALL on the same object that grants it. Without
// the target's list a MySQL role the schema manages loses ALTER, DROP and the
// other privileges PostgreSQL's ALL does not name, and the next run grants ALL
// again.
func (al allPrivilegeLists) declared(key grantIdentity, declared map[grantIdentity]difftypes.GrantRef) bool {
	if _, exists := declared[key]; exists {
		return true
	}
	if _, exists := declared[key.withPrivilege(allPrivilege)]; !exists {
		return false
	}
	return slices.Contains(al.all(al.kind(key)), key.privilege)
}

// revokedIdentities keys every privilege the desired schema revokes, a revoked
// ALL keyed as itself.
type revokedIdentities map[grantIdentity]bool

// covers reports whether the desired schema revokes the privilege key names:
// that privilege, or ALL, on the same object or on the whole of its table.
//
// A revoked ALL covers every privilege the database reports on the object,
// whatever it is called, rather than a list of what ALL names. The list
// differs from one server to the next and grows with releases, and a REVOKE
// that misses a privilege leaves it held: written as PostgreSQL's table list,
// a REVOKE ALL leaves a MySQL 8.4.13 role ALTER, DROP and INDEX, and the next
// plan reads as synced. A privilege ALL leaves out on some server, such as
// CONTROL on SQL Server, is covered too: the declaration says the grantee
// holds nothing on the object, and a member holding CONTROL still reads it.
func (r revokedIdentities) covers(key grantIdentity) bool {
	table := key.onWholeObject()
	return r[key] || r[table] || r[key.withPrivilege(allPrivilege)] || r[table.withPrivilege(allPrivilege)]
}

// takenOptions says where the desired schema takes a grant option the
// database holds from a role it does not manage: where it revokes the
// privilege, and where it revokes the option alone
// ([schemamodel.Grant.GrantOptionRevoked]). A managed role also loses
// omitted options when the declaration describes its grants.
type takenOptions struct {
	described coverage.Set
	revoked   revokedIdentities
	options   map[grantIdentity]bool
}

// covers reports whether the desired schema takes the option on the privilege
// key names.
func (t takenOptions) covers(key grantIdentity) bool {
	return t.revoked.covers(key) || t.options[key]
}

// revokedGrantOptionIdentities keys every privilege whose grant option the
// desired schema revokes alone, keyed as the declared grant is, so the key
// reads back what that grant is compared with.
func revokedGrantOptionIdentities(
	desired *schemamodel.Database,
	sequences columnSequences,
	semantics identifier.Semantics,
) map[grantIdentity]bool {
	revoked := make(map[grantIdentity]bool)
	for _, grant := range desired.Grants {
		if !grant.GrantOptionRevoked {
			continue
		}
		for _, ref := range grantRefsFromGenerated(grant) {
			revoked[sequences.desiredKey(newGrantIdentity(ref, semantics))] = true
		}
	}
	return revoked
}

// revokedGrantIdentities keys every privilege the desired schema revokes.
func revokedGrantIdentities(
	desired *schemamodel.Database,
	sequences columnSequences,
	semantics identifier.Semantics,
) revokedIdentities {
	revoked := make(revokedIdentities)
	for _, grant := range desired.RevokedGrants {
		for _, ref := range grantRefsFromGenerated(grant) {
			revoked[sequences.desiredKey(newGrantIdentity(ref, semantics))] = true
		}
	}
	return revoked
}

// revokeUnmatchedDeclarations keeps a declared revoke when the read did not
// inspect the role's grants, or when the plan creates the target. An unread
// grant is not an absent grant, so the statement lets the server answer for
// the role instead of reporting the declaration satisfied.
//
// An object the plan creates can acquire grants before the revoke: PostgreSQL
// gives PUBLIC EXECUTE on a function the moment CREATE FUNCTION runs, and
// ALTER DEFAULT PRIVILEGES hands a new table's privileges to a role. Without
// the REVOKE in the same plan, the created object holds what the schema
// revokes, and the next comparison plans it again. A REVOKE of a privilege
// not held changes nothing, measured on PostgreSQL 18, so the statement is
// safe whether or not the privilege arrives. planned holds the removals
// already decided, which this does not repeat.
//
// Where a REVOKE on a table takes only a grant on that table, as on MySQL,
// MariaDB and Oracle, a revoke on a table the plan creates is left out when
// nothing else keeps the privilege; see [createdGrants.needsRevoke]. A
// privilege the read reports under the table's name, which MySQL keeps after
// DROP TABLE, is among the planned removals and is revoked there.
//
// A grantee whose revoked privileges on one created object cover everything
// ALL names there gets one REVOKE ALL instead of one statement each. Spelled
// out, the list would name MAINTAIN, and PostgreSQL 16 refuses the word
// (`unrecognized privilege type "maintain"`), so a schema file revoking ALL
// could not be applied there; ALL means what the server has.
func revokeUnmatchedDeclarations(
	desired *schemamodel.Database,
	database *catalog.Database,
	planned map[grantIdentity]difftypes.GrantRef,
	lists allPrivilegeLists,
	sequences columnSequences,
	created createdGrants,
	diff *difftypes.SchemaDiff,
	semantics identifier.Semantics,
) {
	// The column is part of the group: a column privilege and the table
	// privilege of the same name are two privileges, so a column revoke never
	// counts towards a REVOKE ALL on the table.
	type target struct{ role, objectType, object, arguments, column string }
	var order []target
	revoked := make(map[target][]difftypes.GrantRef)
	for _, grant := range desired.RevokedGrants {
		for _, ref := range grantRefsFromGenerated(grant) {
			// planned is keyed as the target compares a grant, so the revoke
			// is too: on PostgreSQL a revoke on FUNCTION f is the removal of
			// the read grant on the routine f, and without the same key the
			// plan revokes it twice.
			if removalCovers(planned, sequences.comparedKey(newGrantIdentity(ref, semantics))) {
				continue
			}
			if database.NotDescribed.Describes(coverage.Role, ref.Role) &&
				(!created.needsRevoke(ref) || !revokedTargetCreated(ref, desired, database, semantics)) {
				continue
			}
			key := target{ref.Role, ref.ObjectType, ref.ObjectName, ref.Arguments, ref.Column}
			if _, seen := revoked[key]; !seen {
				order = append(order, key)
			}
			revoked[key] = append(revoked[key], ref)
		}
	}
	for _, key := range order {
		refs := revoked[key]
		if lists.coversAll(refs) {
			all := refs[0]
			all.Privilege = allPrivilege
			diff.GrantsRemoved = append(diff.GrantsRemoved, all)
			continue
		}
		diff.GrantsRemoved = append(diff.GrantsRemoved, refs...)
	}
}

// createdGrants says which declared revokes on objects a plan creates have a
// privilege to take.
type createdGrants struct {
	tablesTakeOnlyTableGrants     bool
	routinesTakeOnlyRoutineGrants bool
	desired                       *schemamodel.Database
	database                      *catalog.Database
	// all is what ALL grants on each object kind of the target: a revoke of
	// ALL on a table names what it grants on a table.
	all descriptor.AllPrivileges
	// memberships is [GrantOptions.Memberships].
	memberships membershipplan.Declared
	// semantics is how the server stores a name the declaration writes.
	semantics identifier.Semantics
}

// needsRevoke reports whether a declared revoke on an object the plan creates
// has to be planned.
//
// Where a REVOKE on a table takes only a grant on that table, a table the plan
// creates holds no grant on itself before a GRANT in the plan gives it one,
// and the server refuses a revoke of a privilege the grantee does not hold
// there: Error 1147 on MySQL and MariaDB, ORA-01927 on Oracle. Such a revoke
// is left out. It is planned when a grant on the table's database or on every
// table keeps the privilege, held or declared, by the grantee, by PUBLIC or by
// a role either holds, or when the read does not say whether one does. The
// server then answers for the role, where a revoke left out would leave the
// privilege in place with a plan that reads as synced.
//
// A function or a procedure the plan creates is the same where a REVOKE on a
// routine takes only a grant on that routine: it holds no grant before a GRANT
// in the plan gives it one, and MySQL and MariaDB answer a REVOKE on it with
// Error 1403. A grant on a routine of the other kind, which shares the name,
// is no grant on it. PostgreSQL gives PUBLIC EXECUTE on a function it creates
// and takes a revoke of a privilege nobody holds, so there every revoke is
// planned. So is one on Oracle, whose renderer refuses a revoke on a routine:
// left out, the declaration would apply in silence.
func (g createdGrants) needsRevoke(ref difftypes.GrantRef) bool {
	target := grantcover.Target{AllPrivileges: g.all, Semantics: g.semantics, Memberships: g.memberships}
	var covers []grantcover.Cover
	var known bool
	switch kind := strings.ToUpper(ref.ObjectType); {
	case kind == "TABLE" && g.tablesTakeOnlyTableGrants:
		covers, known = grantcover.Find(g.desired, g.database, ref.Role, []string{ref.Privilege}, ref.ObjectName, target)
	case (kind == "FUNCTION" || kind == "PROCEDURE") && g.routinesTakeOnlyRoutineGrants:
		covers, known = grantcover.FindOnRoutine(g.desired, g.database, ref.Role, []string{ref.Privilege}, kind, ref.ObjectName, target)
	default:
		return true
	}
	return !known || len(covers) > 0
}

// removalCovers reports whether the removals already planned take what the
// revoke key names: the privilege itself, or for ALL any privilege of the
// grantee on the object, and on its columns where the revoke is on the whole
// object. A table the plan creates can carry privileges in the catalog: MySQL
// keeps the privileges of a dropped table under its name, and the table
// created in its place holds them. The removals revoke each one, and a
// REVOKE ALL after them has nothing left to take, which MySQL 8.4.13 answers
// with ERROR 1147.
func removalCovers(planned map[grantIdentity]difftypes.GrantRef, key grantIdentity) bool {
	if _, exists := planned[key]; exists {
		return true
	}
	if key.privilege != allPrivilege {
		return false
	}
	for held := range planned {
		held = held.withPrivilege(allPrivilege)
		if held == key || (key.column == "" && held.onWholeObject() == key) {
			return true
		}
	}
	return false
}

// coversAll reports whether refs, all about one grantee and one object, have
// to be spelled ALL: they name it, or they name every privilege it names on a
// kind where ALL does not grant some of them everywhere. Where the list is the
// same on every release and every object the privileges are written out as
// declared.
func (al allPrivilegeLists) coversAll(refs []difftypes.GrantRef) bool {
	named := make(map[string]bool, len(refs))
	for _, ref := range refs {
		named[ref.Privilege] = true
	}
	if named[allPrivilege] {
		return true
	}
	all := al.all(refs[0].ObjectType)
	if len(all) == len(al.required(refs[0].ObjectType)) {
		return false
	}
	return !slices.ContainsFunc(all, func(privilege string) bool { return !named[privilege] })
}

func grantRefsFromGenerated(grant schemamodel.Grant) []difftypes.GrantRef {
	grant.Canonicalize()
	objectType := "TABLE"
	objectName := grant.OnTable
	arguments := ""
	switch {
	case grant.OnDatabase:
		objectType = grantObjectTypeDatabase
		objectName = ""
	case grant.OnObject != "":
		objectType = grant.ObjectKind
		objectName = grant.OnObject
	case grant.OnSchema != "":
		objectType = grantObjectTypeSchema
		objectName = grant.OnSchema
	case grant.OnSequence != "":
		objectType = "SEQUENCE"
		objectName = grant.OnSequence
	case grant.OnRoutine != "":
		objectType = grant.RoutineKind
		objectName = grant.OnRoutine
		arguments = grant.RoutineArguments
	}
	columns := grant.Columns
	if len(columns) == 0 {
		columns = []string{""}
	}
	refs := make([]difftypes.GrantRef, 0, len(grant.Privileges)*len(columns))
	for _, privilege := range grant.Privileges {
		for _, column := range columns {
			refs = append(refs, difftypes.GrantRef{
				Role:       grant.Role,
				Privilege:  strings.ToUpper(strings.TrimSpace(privilege)),
				ObjectType: objectType,
				ObjectName: objectName,
				Arguments:  arguments,
				Column:     column,
				WithOption: grant.WithOption,
			})
		}
	}
	return refs
}

// CurrentGrants returns every grant the read of the database reported, as the
// references a plan names a grant with, sorted. One a selector left out of the
// description on an object it keeps is among them: the selector leaves the
// grant alone, and a plan that creates the object again gives it back. A partial
// revoke is left out: it subtracts a privilege rather than holding one. So is a
// wildcard grant, whose name is a prefix rather than an object, and so is
// what an object's owner holds by default, which the object has again when a
// plan creates it again.
func CurrentGrants(database *catalog.Database) []difftypes.GrantRef {
	if database == nil || len(database.Grants)+len(database.OutOfScope.Grants) == 0 {
		return nil
	}
	held := slices.Concat(database.Grants, database.OutOfScope.Grants)
	refs := make([]difftypes.GrantRef, 0, len(held))
	for _, grant := range held {
		if !grant.IsPartialRevoke && !grant.Wildcard && !grant.OwnerDefault() {
			refs = append(refs, grantRefFromDatabase(grant))
		}
	}
	sortGrantRefs(refs)
	return refs
}

// CurrentPartialRevokes returns every row the read of the database reported
// that takes a privilege away rather than holding one, as the references a
// plan names a grant with, sorted. A privilege an object's owner revoked from
// itself is left out: the object has it again when a plan creates it again.
func CurrentPartialRevokes(database *catalog.Database) []difftypes.GrantRef {
	if database == nil {
		return nil
	}
	var refs []difftypes.GrantRef
	for _, grant := range database.Grants {
		if grant.IsPartialRevoke && !grant.Wildcard && !grant.Implicit && grant.Privilege != "" {
			ref := grantRefFromDatabase(grant)
			ref.Denied = grant.Denied
			refs = append(refs, ref)
		}
	}
	sortGrantRefs(refs)
	return refs
}

func grantRefFromDatabase(grant catalog.Grant) difftypes.GrantRef {
	objectType := strings.ToUpper(strings.TrimSpace(grant.ObjectType))
	objectName := grant.QualifiedTarget()
	if objectType == grantObjectTypeSchema {
		objectName = grant.ObjectName
	}
	return difftypes.GrantRef{
		Role:            grant.Role,
		Privilege:       strings.ToUpper(strings.TrimSpace(grant.Privilege)),
		ObjectType:      objectType,
		ObjectName:      objectName,
		DatabasePattern: grant.DatabasePattern,
		Arguments:       grant.Arguments,
		Column:          strings.TrimSpace(grant.Column),
		WithOption:      grant.WithOption,
		GrantedBy:       grant.GrantedBy,
		ObjectOwner:     grant.ObjectOwner,
	}
}

// preferForeignGrantor keeps a row the connected role cannot reliably revoke
// when several grantors gave the same privilege to one grantee. The planner
// must see that row and refuse before writing a REVOKE that leaves it in place.
func preferForeignGrantor(previous, next difftypes.GrantRef, connectedRole string, superuser bool) bool {
	foreign := func(ref difftypes.GrantRef) bool {
		ownerGrant := superuser && ref.ObjectOwner != "" && ref.GrantedBy == ref.ObjectOwner
		return ref.GrantedBy != "" && ref.GrantedBy != connectedRole && !ownerGrant
	}
	return foreign(next) && !foreign(previous)
}

// grantRemovalPlanned reports whether a grant the desired state leaves out is
// a removal: false when the object it is on lives in a schema the desired
// state does not describe, or is that schema. A grant on the database itself
// lives in no schema.
func grantRemovalPlanned(cov Coverage, grant catalog.Grant) bool {
	if !cov.Desired.Describes(coverage.Grant, grant.Role) {
		return false
	}
	switch strings.ToUpper(strings.TrimSpace(grant.ObjectType)) {
	case grantObjectTypeDatabase:
		return true
	case grantObjectTypeSchema:
		return cov.PlansRemovalIn(grant.ObjectName)
	default:
		return cov.PlansRemovalIn(grant.Schema)
	}
}

// grantRoutineKinds are the object types that name a routine. They are one
// kind in a grant's identity: FUNCTION, PROCEDURE and ROUTINE are three
// spellings of the target, and PostgreSQL resolves ROUTINE to either.
var grantRoutineKinds = map[string]bool{"FUNCTION": true, "PROCEDURE": true, "ROUTINE": true}

// grantIdentity is what makes two grants the same grant: a role, a privilege,
// and the object they are about.
//
// The object is a normalized [tableIdentity] rather than the string it was
// written as, for the reason given on [GrantsWithSemantics]. A SCHEMA grant is
// the exception -- its target is a schema, so there is no owning schema to
// resolve -- and it goes in the schema slot with the table slot left empty,
// which also keeps `GRANT ... ON SCHEMA app` from colliding with
// `GRANT ... ON TABLE app`.
//
// A routine is named by its schema, its name and its argument types, and the
// types go in a field of their own: PostgreSQL overloads a name by them.
type grantIdentity struct {
	// Keep the revoke of a legacy wildcard separate from a literal grant.
	databasePattern string
	role            string
	privilege       string
	objectType      string
	object          tableIdentity
	arguments       string
	// routineKind is FUNCTION or PROCEDURE where the target keeps a function
	// and a procedure of one name apart, and empty otherwise; see
	// [GrantOptions.RoutineKindsApart]. [newGrantIdentity] fills it for every
	// routine, and [columnSequences.comparedKey] clears it where the kinds
	// share a name.
	routineKind string
	// column is the column a table privilege is limited to, empty for the
	// whole object. A column privilege and the table privilege of the same
	// name are two rows in the catalog, so they are two identities. It is
	// keyed the way the target compares column names: on MariaDB `Name` and
	// `name` are one column, and a declaration spelling it one way matches a
	// privilege the catalog spells the other. On MySQL the column of a column
	// privilege compares by its spelling; see [GrantOptions.ColumnsBySpelling].
	column string
}

// onWholeObject is key without its column: the table privilege a revoke of
// which also takes the column privilege.
func (key grantIdentity) onWholeObject() grantIdentity {
	key.column = ""
	return key
}

func newGrantIdentity(ref difftypes.GrantRef, semantics identifier.Semantics) grantIdentity {
	objectType := strings.ToUpper(strings.TrimSpace(ref.ObjectType))
	object := newQualifiedTableIdentity(ref.ObjectName, semantics)
	arguments, routineKind := "", ""
	switch {
	case objectType == grantObjectTypeSchema:
		// A schema grant names a schema, not a table in one, so the schema
		// component carries the name and the table component stays empty.
		object = objectidentity.NewBuilder(semantics).TableParts(ref.ObjectName, "").Key()
	case grantRoutineKinds[objectType]:
		routineKind = objectType
		objectType = "ROUTINE"
		arguments = routineargs.InputTypes(ref.Arguments)
	}
	return grantIdentity{
		role:        roleKey(ref.Role, semantics),
		privilege:   strings.ToUpper(strings.TrimSpace(ref.Privilege)),
		objectType:  objectType,
		object:      object,
		arguments:   arguments,
		routineKind: routineKind,
		column:      semantics.ColumnIdentityKey(strings.TrimSpace(ref.Column)),
	}
}

func sortGrantRefs(refs []difftypes.GrantRef) {
	sort.Slice(refs, func(i, j int) bool {
		if refs[i].ObjectType != refs[j].ObjectType {
			return refs[i].ObjectType < refs[j].ObjectType
		}
		if refs[i].ObjectName != refs[j].ObjectName {
			return refs[i].ObjectName < refs[j].ObjectName
		}
		if refs[i].DatabasePattern != refs[j].DatabasePattern {
			return refs[i].DatabasePattern < refs[j].DatabasePattern
		}
		if refs[i].Arguments != refs[j].Arguments {
			return refs[i].Arguments < refs[j].Arguments
		}
		if refs[i].Column != refs[j].Column {
			return refs[i].Column < refs[j].Column
		}
		if refs[i].Role != refs[j].Role {
			return refs[i].Role < refs[j].Role
		}
		if refs[i].Privilege != refs[j].Privilege {
			return refs[i].Privilege < refs[j].Privilege
		}
		return !refs[i].WithOption && refs[j].WithOption
	})
}

// revokedTargetCreated reports whether a revoked grant names a table or a
// routine the desired schema declares and the database does not have, which is
// an object the plan creates.
//
// Tables and routines are the targets that can hold a privilege the moment
// they exist; a schema or a sequence created by the plan holds none a
// declaration could revoke. A routine is matched by its kind as well, since a
// revoke on PROCEDURE x is about the procedure alone: the MySQL family holds a
// function and a procedure of one name as two routines, and a plan that
// creates the procedure beside an existing function creates the revoke's
// target. ROUTINE names a routine of either kind.
func revokedTargetCreated(
	ref difftypes.GrantRef,
	desired *schemamodel.Database,
	database *catalog.Database,
	semantics identifier.Semantics,
) bool {
	target := newQualifiedTableIdentity(ref.ObjectName, semantics)
	objectType := strings.ToUpper(strings.TrimSpace(ref.ObjectType))
	switch {
	case grantRoutineKinds[objectType]:
		arguments := routineargs.InputTypes(ref.Arguments)
		declared := slices.ContainsFunc(desired.Functions, func(function schemamodel.Function) bool {
			return newQualifiedTableIdentity(function.Name, semantics) == target &&
				routineargs.InputTypes(function.Parameters) == arguments && revokeNamesKind(objectType, function.Kind)
		}) || definesRoutine(desired.FeatureObjects, target, objectType, arguments, semantics)
		present := slices.ContainsFunc(database.Functions, func(function catalog.Function) bool {
			return newQualifiedTableIdentity(function.QualifiedName(), semantics) == target &&
				routineargs.InputTypes(function.Signature()) == arguments && revokeNamesKind(objectType, function.Kind)
		}) || definesRoutine(database.FeatureObjects, target, objectType, arguments, semantics)
		return declared && !present
	case objectType == "TABLE":
		declared := slices.ContainsFunc(desired.Tables, func(table schemamodel.Table) bool {
			return newQualifiedTableIdentity(table.QualifiedName(), semantics) == target
		})
		present := slices.ContainsFunc(database.Tables, func(table catalog.Table) bool {
			return newQualifiedTableIdentity(table.QualifiedName(), semantics) == target
		})
		return declared && !present
	default:
		return false
	}
}

// definesRoutine reports whether one of the objects defines the routine a grant
// on objectType names, such as a PostgreSQL aggregate, which GRANT names as a
// function.
func definesRoutine(objects schemaext.Objects, target tableIdentity, objectType, arguments string, semantics identifier.Semantics) bool {
	return revokeNamesKind(objectType, schemamodel.FunctionKindFunction) &&
		slices.ContainsFunc(schemaext.DefinedRoutines(objects), func(routine schemaext.DefinedRoutine) bool {
			name := schemamodel.QualifyTableName(routine.ID.Schema.Authored(), routine.ID.Name.Source)
			return newQualifiedTableIdentity(name, semantics) == target && routineargs.InputTypes(routine.Arguments()) == arguments
		})
}

// revokeNamesKind reports whether a revoke on objectType, FUNCTION, PROCEDURE
// or ROUTINE, names a routine of kind, the model's "function" or "procedure"
// and a function where empty.
func revokeNamesKind(objectType, kind string) bool {
	procedure := strings.EqualFold(strings.TrimSpace(kind), schemamodel.FunctionKindProcedure)
	switch objectType {
	case "FUNCTION":
		return !procedure
	case "PROCEDURE":
		return procedure
	default:
		return true
	}
}
