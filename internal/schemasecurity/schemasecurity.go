// Package schemasecurity reports security findings over a schema Ptah has
// read, without a hosted service, an account, or a second copy of the schema.
//
// The input is the schema itself rather than a migration diff. Every analyzer
// in migration/lint answers "is this change safe"; these answer "is this state
// safe" -- who holds which privilege, which tables are reachable without a
// row-level policy, which routines run as their owner. That is a different
// question over a different input, which is why it is a sibling package rather
// than a rule family inside the linter (stokaro/ptah#1035).
//
// # Severity
//
// Findings carry [risk.Severity], the same vocabulary migration lint, the
// safety report and the SARIF export already speak. A second scale would mean
// two answers to "how bad is this" in one binary, and every gate and exit code
// would have to map between them. `info` reports and never blocks, `warning`
// asks for review, `error` blocks -- which is the distinction a security
// finding needs.
//
// # What a finding is not
//
// It is not a claim about a running system. Analysis reads what the schema
// declares or what a catalog reported; it does not attempt an access, and it
// cannot see a privilege granted outside the objects Ptah models. A clean
// report means "nothing here matched a rule", never "this database is secure".
package schemasecurity

import (
	"cmp"
	"slices"
	"strconv"
	"strings"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/feature/pgpolicy"
	"ptah.run/feature/synonym"
	"ptah.run/migration/risk"
)

// publicRole is the pseudo-role every engine grants to when a grant names no
// principal. It is compared case-insensitively because a catalog reports it in
// its own case and an annotation is written in the author's.
const publicRole = "PUBLIC"

// Subject is the object a finding is about, so a caller can attach the finding
// to a node of a graph rather than to a line of text.
type Subject struct {
	// Kind identifies the object, such as a table, view, routine or schema.
	Kind string `json:"kind"`
	// Name is the object's name as the schema states it.
	Name string `json:"name"`
}

// Detail is the structured half of a finding.
//
// A message alone cannot be acted on by anything but a human reader, and the
// suggestion for most of these rules names the very values here: which
// privileges, which roles. They are separate fields rather than a formatted
// string so a consumer can group, filter, or diff them.
type Detail struct {
	// Privileges are the privilege names the finding is about, upper-cased and
	// sorted.
	Privileges []string `json:"privileges,omitempty"`
	// Roles are the roles the finding is about, sorted.
	Roles []string `json:"roles,omitempty"`
	// Language is the routine's language, where the finding is about one.
	Language string `json:"language,omitempty"`
	// Reach is the measurement behind a reach finding.
	Reach *ReachDetail `json:"reach,omitempty"`
}

// Finding is one result.
type Finding struct {
	// Code is the stable identifier a policy names to select or silence the
	// rule.
	Code string `json:"code"`
	// Severity is what a gate reads. See the package comment.
	Severity risk.Severity `json:"severity"`
	// Subject is the object the finding attaches to.
	Subject Subject `json:"subject"`
	// Message states what was found.
	Message string `json:"message"`
	// Detail carries the values the message summarizes.
	Detail Detail `json:"detail,omitzero"`
	// Suggestion is what to do about it, and is never empty: a finding with no
	// remediation is a complaint.
	Suggestion string `json:"suggestion"`
}

// Summary counts findings by severity, which is what a report header shows and
// what a gate compares against a threshold.
type Summary struct {
	Info    int `json:"info"`
	Warning int `json:"warning"`
	Error   int `json:"error"`
}

// Report is the full result of an analysis.
type Report struct {
	// Findings are sorted by code, then subject, so two runs over an unchanged
	// schema produce identical output and a diff means something changed.
	Findings []Finding `json:"findings"`
	// Summary counts Findings by severity.
	Summary Summary `json:"summary"`
	// SkippedRules names rules that did not run because the target cannot
	// express what they check, with the reason. OWN01 is also named here when
	// it checked only some owners, and its reason names the owners it could not
	// check.
	//
	// Printed rather than omitted: a rule that silently did not run is
	// indistinguishable from one that found nothing, and the difference is the
	// whole value of a clean report.
	SkippedRules []SkippedRule `json:"skipped_rules,omitempty"`
}

// SkippedRule is one rule that did not run, and why.
type SkippedRule struct {
	Code   string `json:"code"`
	Reason string `json:"reason"`
}

// RoleMembership is one role-in-role edge the analysis reads: Member holds
// everything Role grants.
//
// It is passed in rather than read from the schema because Ptah models
// membership as a property of the live server rather than of a desired state:
// a caller holding a catalog read has it, and one holding a schema file does
// not (stokaro/ptah#1950).
type RoleMembership struct {
	// Role is the role whose privileges are granted.
	Role string
	// Member is the role that receives them.
	Member string
	// AdminOption reports whether the edge grants the right to grant the role
	// onward rather than evidence that somebody uses it. See
	// [heldForItsPrivileges] for why the two rules here read it.
	AdminOption bool
}

// ObjectOwner is one object and the role that owns it.
//
// Passed in for the same reason memberships are: Ptah models no ownership in a
// desired state, so a caller holding a catalog read has it and one holding a
// schema file does not (stokaro/ptah#1950).
// OwnerRevoke is one privilege an object's owner holds by default and revoked
// from itself.
type OwnerRevoke struct {
	// Kind is the object kind: table, sequence, schema. A view's privileges
	// are a table's.
	Kind string
	// Name is the object's name.
	Name string
	// Owner is the role that owns it.
	Owner string
	// Privilege is the privilege the owner gave up.
	Privilege string
}

type ObjectOwner struct {
	// Kind is the object kind: table, view, sequence, schema.
	Kind string
	// Name is the object's name.
	Name string
	// Owner is the role that owns it.
	Owner string
	// OwnerCanLogin reports whether that role can log in, which is the whole
	// question OWN01 asks. It is a fact the caller read rather than one this
	// package infers from the described roles: the owner of everything on a
	// default PostgreSQL database is a role Ptah deliberately does not
	// describe.
	//
	// Nil means the read did not establish it. OWN01 then leaves the object
	// unchecked and says so, rather than taking the owner for a role that
	// cannot log in.
	OwnerCanLogin *bool
}

// RoleObjectUsage is one observation that a role used an object.
//
// It is passed in for a stronger reason than ownership and membership are: a
// privilege is not use, and no catalog Ptah reads keeps this. A role holding
// SELECT on a table it has never read looks identical, in every catalog, to one
// that reads it hourly. PostgreSQL's pg_stat_user_tables counts scans without
// attributing them to a role; pg_stat_statements attributes to a userid but is
// an extension a database may not have, is reset on demand, and records
// statement text rather than the object graph; MySQL and MariaDB keep no
// equivalent; SQL Server's sys.dm_db_index_usage_stats attributes nothing to a
// principal.
//
// So the signal is the caller's to collect -- from pg_stat_statements, from an
// audit stream, from anything that observed real access -- and ROL01 reports
// itself skipped without one rather than reporting every grant as unused
// (stokaro/ptah#1961).
type RoleObjectUsage struct {
	// Role is the role observed using the object.
	Role string
	// Kind matches the grant target, such as table, function, or procedure.
	Kind string
	// Name includes the argument types for a routine, such as f(integer).
	Name string
}

// Options selects what the analysis can check.
type Options struct {
	// OwnerRevokes are the privileges an object's owner holds by default and
	// revoked from itself, as the read reports them apart from the grants.
	// OWN02 reads them, under the same gate as OWN01: it runs where the read
	// reports object owners, and an empty slice then means no owner revoked
	// anything.
	OwnerRevokes []OwnerRevoke
	// ObjectOwners are the owners of the objects under analysis.
	//
	// Nil means the caller did not read them and OWN01 reports itself skipped;
	// an empty non-nil slice means it read them and there are none. OWN01
	// still checks the other owners when one owner's login state is unknown,
	// and names that owner in SkippedRules.
	ObjectOwners []ObjectOwner
	// RoleMemberships are the role-in-role edges of the target.
	//
	// A NIL slice means the caller did not read them, and the rules that need
	// them are reported as skipped. An EMPTY non-nil slice means the caller
	// read them and there are none, and those rules run: a server whose roles
	// have no members is exactly what ROL04 is about. "Not read" and "none"
	// are different answers, and only the second one makes a clean report mean
	// something.
	RoleMemberships []RoleMembership
	// RoleObjectUsage records which roles were observed using which objects.
	//
	// A NIL slice means the caller collected no usage data, and ROL01 is
	// reported as skipped. An EMPTY non-nil slice means the caller collected it
	// and observed no access at all, and ROL01 runs -- a window in which
	// nothing was used is a real answer, and it is the answer that makes every
	// grant in it unused.
	//
	// The distinction matters more here than for the other signals, because the
	// two states produce opposite reports: "not collected" must say nothing,
	// and "collected, nothing used" must name every grant.
	RoleObjectUsage []RoleObjectUsage
	// Capabilities is the set the target resolves, and it decides which rules
	// can run: a rule about row-level security has nothing to say where the
	// target does not model it, and firing it there would report every granted
	// table on MySQL.
	//
	// It is a capability set rather than a dialect name because the answer can
	// depend on the version -- PostgreSQL gained row-level security in 9.5 --
	// and because a live caller already holds the set its session resolved,
	// refinements included. An empty set runs no capability-gated rule and says
	// so in SkippedRules.
	Capabilities capability.Capabilities
	// Reach is what roles/read-reach and roles/write-reach measure over. Nil
	// means the caller could not establish it, and both rules report
	// themselves skipped; see [ReachFromCatalog].
	Reach *Reach
	// DatabasePath is the absolute path of the database db was read from,
	// such as YDB's /local, and empty for a declaration. A finding about a
	// grant on the database itself names the database by it, and by its kind
	// when it is empty.
	DatabasePath string
	// PublicIsRole reports a database in which PUBLIC names a role rather
	// than every role, as [ptah.run/catalog.Database.PublicIsRole] says: MySQL
	// lets CREATE ROLE PUBLIC create one. PRV03 then reports no grant to it,
	// and ROL01 reads its grants as any other role's.
	PublicIsRole bool
	// DefaultSchema is the schema an unqualified name in db resolves to, such
	// as SQL Server's dbo, or empty where the caller does not know one. A read
	// of a SQL Server database names a routine of dbo without its schema and a
	// grant on it with the schema, so PRV01 compares the names with this
	// schema's qualifier dropped.
	DefaultSchema string
}

// Analyze runs every rule over db and returns their findings.
//
// A nil database is analyzed as an empty one: a caller that read nothing gets
// an empty report rather than an error, and an empty report is a true statement
// about an empty schema.
func Analyze(db *schemamodel.Database, opts Options) Report {
	if db == nil {
		db = &schemamodel.Database{}
	}

	report := Report{Findings: make([]Finding, 0), SkippedRules: make([]SkippedRule, 0)}
	if !opts.PublicIsRole {
		report.Findings = append(report.Findings, findPublicGrants(db, opts.DatabasePath, opts.DefaultSchema)...)
	}
	report.Findings = append(report.Findings, findDefinerRoutines(db)...)

	if opts.Capabilities.Has(capability.RowLevelSecurity) {
		report.Findings = append(report.Findings, findGrantedTablesWithoutRLS(db, opts.DefaultSchema)...)
		report.Findings = append(report.Findings, findRLSBypasses(db, opts)...)
	} else {
		report.SkippedRules = append(report.SkippedRules, SkippedRule{
			Code:   "PRV01",
			Reason: "the target does not model row-level security",
		})
	}

	if opts.ObjectOwners != nil {
		report.Findings = append(report.Findings, findOwnersMissingDefaultPrivileges(opts.OwnerRevokes)...)
		report.Findings = append(report.Findings, findObjectsOwnedByALoginRole(opts.ObjectOwners)...)
		if unknown := ownersWithUnknownLogin(opts.ObjectOwners); len(unknown) > 0 {
			report.SkippedRules = append(report.SkippedRules, SkippedRule{
				Code: "OWN01",
				Reason: "the read did not establish whether " + strings.Join(unknown, ", ") +
					" can log in, so the objects they own were not checked",
			})
		}
	} else {
		report.SkippedRules = append(report.SkippedRules,
			SkippedRule{Code: "OWN01", Reason: "object ownership was not read for this source"},
			SkippedRule{Code: "OWN02", Reason: "object ownership was not read for this source"})
	}

	if opts.RoleObjectUsage != nil {
		report.Findings = append(report.Findings, findGrantsOnUnusedObjects(db, opts)...)
	} else {
		report.SkippedRules = append(report.SkippedRules, SkippedRule{
			Code: "ROL01",
			Reason: "no role usage data was supplied; a privilege is not use, and no catalog " +
				"records which roles read which objects",
		})
	}

	if opts.RoleMemberships != nil {
		report.Findings = append(report.Findings, findRolesWithNoMembers(db, opts.RoleMemberships, opts.DatabasePath)...)
		report.Findings = append(report.Findings, findOverlappingRoles(db, opts.RoleMemberships, opts.DatabasePath)...)
	} else {
		report.SkippedRules = append(report.SkippedRules,
			SkippedRule{Code: "ROL03", Reason: "role membership was not read for this source"},
			SkippedRule{Code: "ROL04", Reason: "role membership was not read for this source"},
		)
	}

	if opts.Reach != nil {
		findings, skipped := findBroadReach(opts.Reach)
		report.Findings = append(report.Findings, findings...)
		report.SkippedRules = append(report.SkippedRules, skipped...)
	} else {
		const reason = "the access no object grant states -- superuser, predefined roles, " +
			"server-wide privileges -- was not read for this source, so a role's reach would be measured short"
		report.SkippedRules = append(report.SkippedRules,
			SkippedRule{Code: ReadReachRule, Reason: reason},
			SkippedRule{Code: WriteReachRule, Reason: reason},
		)
	}

	slices.SortFunc(report.Findings, func(a, b Finding) int {
		return cmp.Or(
			cmp.Compare(a.Code, b.Code),
			cmp.Compare(a.Subject.Kind, b.Subject.Kind),
			cmp.Compare(a.Subject.Name, b.Subject.Name),
			cmp.Compare(a.Message, b.Message),
		)
	})
	report.Summary = summarize(report.Findings)
	return report
}

// findPublicGrants implements PRV03.
//
// A grant to PUBLIC reaches every current and future role, including ones
// created after the grant was written, so it is the one privilege statement
// whose blast radius is not visible from the statement.
func findPublicGrants(db *schemamodel.Database, databasePath, defaultSchema string) []Finding {
	relations := grantRelations(db, defaultSchema)
	byObject := make(map[Subject][]string)
	for _, grant := range db.Grants {
		if !strings.EqualFold(grant.Role, publicRole) {
			continue
		}
		if isShippedDefaultPublicGrant(grant) {
			continue
		}
		object, kind := grantTarget(databasePath, grant)
		if object == "" {
			continue
		}
		subject := Subject{Kind: kind, Name: object}
		if kind == "table" {
			subject = relations.subject(object, defaultSchema)
		}
		byObject[subject] = append(byObject[subject], grant.Privileges...)
	}
	findings := make([]Finding, 0, len(byObject))
	for subject, grants := range byObject {
		privileges := normalizedPrivileges(grants)
		findings = append(findings, Finding{
			Code:     "PRV03",
			Severity: risk.Warning,
			Subject:  subject,
			Message: "privileges on " + subject.Kind + " " + subject.Name + " are granted to " + publicRole +
				", which every role holds (" + strings.Join(privileges, ", ") + ")",
			Detail:     Detail{Privileges: privileges, Roles: []string{publicRole}},
			Suggestion: "grant to a named role and let members inherit it, so the grant names who holds it",
		})
	}
	return findings
}

// findDefinerRoutines implements PRV02.
//
// A SECURITY DEFINER routine runs with its owner's privileges, so whoever may
// execute it acts as that owner for the length of the call. That is the point
// of the setting and also its risk, which is why this is info rather than
// warning: the finding is "this exists and is worth reading", not "this is
// wrong".
func findDefinerRoutines(db *schemamodel.Database) []Finding {
	findings := make([]Finding, 0)
	for _, function := range db.Functions {
		if !strings.EqualFold(strings.TrimSpace(function.Security), "DEFINER") {
			continue
		}
		findings = append(findings, Finding{
			Code:     "PRV02",
			Severity: risk.Info,
			Subject:  Subject{Kind: "routine", Name: function.Name},
			Message: "routine " + function.Name + " runs as its owner, so every caller that may " +
				"execute it acts with the owner's privileges",
			Detail: Detail{Language: function.Language},
			Suggestion: "qualify the object names in its body or pin search_path, and grant EXECUTE " +
				"only to roles that should act as the owner",
		})
	}
	return findings
}

// findGrantedTablesWithoutRLS implements PRV01.
//
// Group privileges by relation. A DELETE grant does not imply SELECT,
// and a view needs a review of its base relations.
//
// Row-level security is a property of a table, so a grant on a routine, a
// sequence or a synonym is not one. SQL Server and Oracle name such an object
// in a grant with no kind, as `GRANT EXECUTE ON dbo.p` and `GRANT SELECT ON
// dbo.syn` do, and their grants carry it in OnTable; a grant whose target names
// such an object of the schema, and no table or view, is left out
// ([otherObjectTargets]).
func findGrantedTablesWithoutRLS(db *schemamodel.Database, defaultSchema string) []Finding {
	others := otherObjectTargets(db, defaultSchema)
	relations := grantRelations(db, defaultSchema)
	protected := make(map[string]bool, len(db.RLSEnabledTables))
	for _, enabled := range db.RLSEnabledTables {
		protected[relationKey(enabled.Table, defaultSchema)] = true
	}
	// The row-security owner's switches are a facet of the table.
	for _, table := range db.Tables {
		state, found, err := schemaext.FacetAs[*pgpolicy.DesiredTableState](table.Facets, pgpolicy.TableStateKind)
		if err == nil && found && state.Enabled {
			protected[relationKey(table.QualifiedName(), defaultSchema)] = true
		}
	}

	roles := make(map[string]map[string]bool, len(db.Grants))
	privileges := make(map[string]map[string]bool, len(db.Grants))
	for _, grant := range db.Grants {
		key := relationKey(grant.OnTable, defaultSchema)
		if key == "" || protected[key] || others[key] {
			continue
		}
		table := relations.subject(grant.OnTable, defaultSchema).Name
		if roles[table] == nil {
			roles[table] = make(map[string]bool)
			privileges[table] = make(map[string]bool)
		}
		roles[table][grant.Role] = true
		for _, privilege := range normalizedPrivileges(grant.Privileges) {
			privileges[table][privilege] = true
		}
	}

	findings := make([]Finding, 0, len(roles))
	for _, table := range tableNames(roles) {
		subject := relations.subject(table, defaultSchema)
		detail := Detail{Privileges: sortedKeys(privileges[table]), Roles: sortedKeys(roles[table])}
		message := "table " + table + " has no row-level security enabled for " + strings.Join(detail.Privileges, ", ")
		suggestion := "review these privileges and the row policies that apply to each operation"
		switch {
		case subject.Kind == "view":
			message = "view " + table + " grants " + strings.Join(detail.Privileges, ", ") + " to a role"
			suggestion = "review the view definition, its execution identity and the policies on the underlying tables"
		case privileges[table]["SELECT"]:
			message = "table " + table + " is granted to a role and has no row-level security enabled, so a granted role reads every row"
			suggestion = "enable row-level security and declare a policy, or record that the whole table is meant to be readable by these roles"
		}
		findings = append(findings, Finding{
			Code: "PRV01", Severity: risk.Info, Subject: subject, Detail: detail,
			Message: message, Suggestion: suggestion,
		})
	}
	return findings
}

// otherObjectTargets is the names of the routines, the sequences and the
// synonyms db holds, less the names a table or a view of db holds as well,
// each as [relationKey] spells it. A routine, like a view, keeps its schema in
// its name. A type is not among them: SQL Server grants on a type through
// TYPE::, a class of its own that no grant in OnTable carries.
func otherObjectTargets(db *schemamodel.Database, defaultSchema string) map[string]bool {
	others := make(map[string]bool, len(db.Functions)+len(db.Sequences))
	for _, function := range db.Functions {
		others[relationKey(function.Name, defaultSchema)] = true
	}
	for _, sequence := range db.Sequences {
		others[relationKey(qualifiedName(sequence.Schema, sequence.Name), defaultSchema)] = true
	}
	for _, ref := range db.FeatureObjects.Refs() {
		if ref.Kind == objectidentity.Kind(synonym.Kind) {
			others[relationKey(qualifiedName(ref.Schema.Source, ref.Name.Source), defaultSchema)] = true
		}
	}
	for _, table := range db.Tables {
		delete(others, relationKey(table.QualifiedName(), defaultSchema))
	}
	for _, view := range db.Views {
		delete(others, relationKey(view.Name, defaultSchema))
	}
	return others
}

// qualifiedName is schema.name, or name alone without a schema.
func qualifiedName(schema, name string) string {
	if strings.TrimSpace(schema) == "" {
		return name
	}
	return schema + "." + name
}

// relationKey is a qualified name without the qualifier of the default
// schema, so an object named with that schema and one named without it read
// as one object.
func relationKey(name, defaultSchema string) string {
	name = strings.TrimSpace(name)
	if defaultSchema == "" {
		return name
	}
	if unqualified, found := strings.CutPrefix(name, defaultSchema+"."); found {
		return unqualified
	}
	return name
}

// isShippedDefaultPublicGrant reports whether a grant is one the engine itself
// creates, rather than one somebody wrote.
//
// PostgreSQL ships USAGE on schema public to PUBLIC in every database it
// creates. Reporting it would fire this rule on every PostgreSQL database that
// has ever existed, and a finding present in every report is one a reader
// learns to skip -- taking the rest of the rule with it.
//
// The exclusion is narrow on purpose: USAGE alone, on the schema named public.
// CREATE on that schema is NOT excluded, because PostgreSQL 15 revoked it from
// PUBLIC by default, so a database that still grants it is stating something
// rather than inheriting it. The schema keeps its bytes and its case, since
// " public" and "PUBLIC" are other schemas that PostgreSQL ships nothing on.
func isShippedDefaultPublicGrant(grant schemamodel.Grant) bool {
	if grant.OnSchema != "public" {
		return false
	}
	privileges := normalizedPrivileges(grant.Privileges)
	return len(privileges) == 1 && privileges[0] == "USAGE"
}

// findObjectsOwnedByALoginRole implements OWN01.
//
// An object owned by a role somebody logs in as can be dropped or altered by
// whoever holds that password, and the privilege cannot be revoked without
// changing the owner: an owner is not a grant. Owning through a NOLOGIN group
// role instead makes the right revocable, because membership is.
//
// ONE finding per owning role rather than one per object. The finding is
// common -- PostgreSQL makes the creating role the owner, and most schemas are
// created by the account the application connects as -- so a per-object rule
// would bury every other finding under a list of every table. Aggregating
// keeps it readable and keeps its severity honest: this is worth knowing, not
// worth blocking.
func findObjectsOwnedByALoginRole(owners []ObjectOwner) []Finding {
	owned := make(map[string]map[string]bool, len(owners))
	for _, owner := range owners {
		name := strings.TrimSpace(owner.Owner)
		if name == "" || owner.OwnerCanLogin == nil || !*owner.OwnerCanLogin {
			continue
		}
		if owned[name] == nil {
			owned[name] = make(map[string]bool)
		}
		owned[name][strings.TrimSpace(owner.Kind)+" "+strings.TrimSpace(owner.Name)] = true
	}

	findings := make([]Finding, 0, len(owned))
	for _, role := range sortedKeys(setOfOwners(owned)) {
		objects := sortedKeys(owned[role])
		findings = append(findings, Finding{
			Code:     "OWN01",
			Severity: risk.Info,
			Subject:  Subject{Kind: "role", Name: role},
			Message: "role " + role + " can log in and owns " + strconv.Itoa(len(objects)) +
				" object(s), so whoever holds its password can drop or alter them",
			Detail:     Detail{Roles: []string{role}, Privileges: objects},
			Suggestion: "own them with a role that cannot log in and grant membership in it instead",
		})
	}
	return findings
}

// findOwnersMissingDefaultPrivileges reports OWN02: an object whose owner
// revoked from itself privileges the object type gives its owner by default.
// The owner keeps what ownership itself grants -- it may still alter or drop
// the object, and grant the privileges back -- but a statement that needs a
// revoked privilege fails for it, which an application connecting as the owner
// meets as "permission denied" on its own table.
//
// One finding per object, naming the owner and the privileges it lacks. The
// read reports the owner's direct ACL entry, so a privilege the owner reaches
// through PUBLIC or through a role it belongs to is still reported as missing:
// that path is somebody else's grant and changes without the owner. Ptah plans
// no GRANT for a privilege a schema does not manage, so the finding is the only
// place such a revoke shows; a schema comparison reports the same objects as
// unmanaged owner privileges.
func findOwnersMissingDefaultPrivileges(revokes []OwnerRevoke) []Finding {
	type object struct{ kind, name, owner string }
	missing := make(map[object]map[string]bool)
	for _, revoke := range revokes {
		at := object{kind: strings.TrimSpace(revoke.Kind), name: strings.TrimSpace(revoke.Name), owner: strings.TrimSpace(revoke.Owner)}
		if at.name == "" || at.owner == "" || strings.TrimSpace(revoke.Privilege) == "" {
			continue
		}
		if missing[at] == nil {
			missing[at] = make(map[string]bool)
		}
		missing[at][strings.ToUpper(strings.TrimSpace(revoke.Privilege))] = true
	}
	findings := make([]Finding, 0, len(missing))
	for at, privileges := range missing {
		names := sortedKeys(privileges)
		findings = append(findings, Finding{
			Code:     "OWN02",
			Severity: risk.Warning,
			Subject:  Subject{Kind: at.kind, Name: at.name},
			Message: "owner " + at.owner + " of " + at.kind + " " + at.name + " lacks " + strings.Join(names, ", ") +
				", which PostgreSQL gives an owner by default",
			Detail: Detail{Roles: []string{at.owner}, Privileges: names},
			Suggestion: "declare the privileges the owner should hold, grant them back if the revoke was an accident, " +
				"or leave them revoked if it was deliberate",
		})
	}
	return findings
}

// setOfOwners turns the owner map into a set, so sortedKeys can order it.
func setOfOwners(owned map[string]map[string]bool) map[string]bool {
	keys := make(map[string]bool, len(owned))
	for key := range owned {
		keys[key] = true
	}
	return keys
}

// ownersWithUnknownLogin names, sorted and once each, the owners whose login
// state the read did not establish. OWN01 cannot answer for them, and an
// owner taken for one that cannot log in would hide exactly the finding the
// rule exists to report.
func ownersWithUnknownLogin(owners []ObjectOwner) []string {
	unknown := make(map[string]bool)
	for _, owner := range owners {
		if name := strings.TrimSpace(owner.Owner); name != "" && owner.OwnerCanLogin == nil {
			unknown[name] = true
		}
	}
	return sortedKeys(unknown)
}

// findGrantsOnUnusedObjects implements ROL01.
//
// A role holding privileges on an object it never touches is privilege nobody
// is exercising, and the remedy is to revoke it. The rule cannot be answered
// from a schema -- see [RoleObjectUsage] -- so it runs only over a usage signal
// the caller collected, and the caller decides what window that signal covers.
//
// PUBLIC is skipped. Usage cannot be attributed to it (every role holds it, so
// an observation naming a real role says nothing about the PUBLIC grant), and a
// privilege granted to PUBLIC is already PRV03's finding with a better
// suggestion. Reporting it here as well would mean two findings and two
// remedies for one grant. Where PUBLIC is a role of that name
// ([Options.PublicIsRole]), its grants are read as any other role's.
//
// Severity is Warning rather than Error: the signal is a window, and a window
// is evidence of absence only for as long as it covers. A quarterly job that
// did not run inside it holds a privilege this rule will name.
func findGrantsOnUnusedObjects(db *schemamodel.Database, opts Options) []Finding {
	used := make(map[string]bool, len(opts.RoleObjectUsage))
	for _, observation := range opts.RoleObjectUsage {
		role := observation.Role
		name := strings.TrimSpace(observation.Name)
		if role == "" || name == "" {
			continue
		}
		used[usageKey(role, observation.Kind, name)] = true
	}

	findings := make([]Finding, 0)
	for _, grant := range db.Grants {
		role := grant.Role
		if role == "" || !opts.PublicIsRole && strings.EqualFold(role, publicRole) {
			continue
		}
		object, kind := grantTarget(opts.DatabasePath, grant)
		if object == "" {
			continue
		}
		if used[usageKey(role, kind, object)] || usedUnder(used, usageKey(role, kind, object)) {
			continue
		}
		findings = append(findings, Finding{
			Code:     "ROL01",
			Severity: risk.Warning,
			Subject:  Subject{Kind: kind, Name: object},
			Message: "role " + role + " holds privileges on " + kind + " " + object +
				", which it was not observed using",
			Detail:     Detail{Privileges: normalizedPrivileges(grant.Privileges), Roles: []string{role}},
			Suggestion: "revoke the privileges, or widen the usage window if the access is periodic",
		})
	}
	return findings
}

// usedUnder reports a wildcard grant, app.logs_*, one of whose objects was
// observed in use. key is the [usageKey] of the grant.
func usedUnder(used map[string]bool, key string) bool {
	prefix, wildcard := strings.CutSuffix(key, "*")
	if !wildcard {
		return false
	}
	for observed := range used {
		if strings.HasPrefix(observed, prefix) {
			return true
		}
	}
	return false
}

// usageKey is the identity a grant and an observation are matched on.
//
// Case-insensitive on every part, for the reason the package already folds a
// role name: a catalog reports an identifier in its own case and a usage
// collector reports whatever its source recorded, and a rule that fired because
// one of them said `Orders` would be reporting a spelling.
func usageKey(role, kind, name string) string {
	return strings.ToLower(role) + "\x00" + strings.ToLower(strings.TrimSpace(kind)) + "\x00" + strings.ToLower(name)
}

// findRolesWithNoMembers implements ROL04.
//
// A role that cannot log in and that nobody holds grants its privileges to
// nobody. That is not an attack, which is why it is info: it is surface that
// looks maintained and is not, and the next `GRANT role TO someone` activates
// whatever it accumulated while nobody was reading it.
//
// A login role with no members is NOT reported. It is its own principal, and
// reporting every application account would bury the rule that matters.
func findRolesWithNoMembers(db *schemamodel.Database, memberships []RoleMembership, databasePath string) []Finding {
	held := make(map[string]bool, len(memberships))
	for _, membership := range memberships {
		if !heldForItsPrivileges(membership) {
			continue
		}
		held[membership.Role] = true
	}

	findings := make([]Finding, 0)
	for _, role := range db.Roles {
		name := role.Name
		if name == "" || role.Login || held[name] {
			continue
		}
		findings = append(findings, Finding{
			Code:     "ROL04",
			Severity: risk.Info,
			Subject:  Subject{Kind: "role", Name: name},
			Message: "role " + name + " cannot log in and has no members, so nothing it is " +
				"granted reaches anybody",
			Detail:     Detail{Privileges: privilegesOfRole(db, name, databasePath)},
			Suggestion: "grant it to the roles that should hold it, or drop it with its privileges",
		})
	}
	return findings
}

// heldForItsPrivileges reports whether an edge is evidence that somebody uses
// the role, as opposed to the right to grant it onward.
//
// Measured on MariaDB 11.8: `CREATE ROLE reader` inserts
// `(root, reader, Admin_option='Y')` into mysql.roles_mapping by itself, so
// every role on every MariaDB server is "held" by whoever created it. Counting
// that edge makes ROL04 unable to fire at all and makes ROL03 name the creator
// on every server -- a rule that reports nothing and a rule that reports the
// same thing everywhere. MySQL 8.4's mysql.role_edges carries no such row: the
// two engines record the same GRANT differently.
//
// The cost is stated rather than hidden: an explicit `WITH ADMIN OPTION` grant
// to a real user is ignored here too, so ROL04 can name a role that one
// administrator could also use. That is the safe direction for an advisory
// rule -- a finding a reader can dismiss beats a finding that never appears.
func heldForItsPrivileges(membership RoleMembership) bool {
	return !membership.AdminOption
}

// findOverlappingRoles implements ROL03.
//
// Two roles held by one member that grant nearly the same privileges are two
// names for one thing: revoking one changes nothing, and a reader checking what
// a principal can do has to read both to find out that it did not matter.
//
// The threshold is written down rather than tuned: at least two shared
// privileges, and at least half of the smaller role's set. One shared privilege
// is a coincidence on any real schema, and a fraction below half describes
// roles that genuinely differ.
func findOverlappingRoles(db *schemamodel.Database, memberships []RoleMembership, databasePath string) []Finding {
	privileges := make(map[string]map[string]bool, len(db.Roles))
	for _, role := range db.Roles {
		privileges[role.Name] = privilegeSetOfRole(db, role.Name, databasePath)
	}

	byMember := make(map[string][]string, len(memberships))
	for _, membership := range memberships {
		if !heldForItsPrivileges(membership) {
			continue
		}
		member := membership.Member
		byMember[member] = append(byMember[member], membership.Role)
	}

	findings := make([]Finding, 0)
	for _, member := range sortedKeys(setOf(byMember)) {
		roles := byMember[member]
		slices.Sort(roles)
		for i := range roles {
			for j := i + 1; j < len(roles); j++ {
				shared, ratio := overlap(privileges[roles[i]], privileges[roles[j]])
				if len(shared) < 2 || ratio < 0.5 {
					continue
				}
				findings = append(findings, Finding{
					Code:     "ROL03",
					Severity: risk.Info,
					Subject:  Subject{Kind: "role", Name: member},
					Message: "roles " + roles[i] + " and " + roles[j] + " are both held by " + member +
						" and grant " + strconv.Itoa(len(shared)) + " of the same privileges (" +
						strconv.Itoa(int(ratio*100)) + "% of the smaller one)",
					Detail:     Detail{Privileges: shared, Roles: []string{roles[i], roles[j]}},
					Suggestion: "consolidate them, or record what the difference between them is for",
				})
			}
		}
	}
	return findings
}

// privilegeSetOfRole is every privilege a role holds, keyed by privilege and
// object so that SELECT on one table and SELECT on another are different
// members.
func privilegeSetOfRole(db *schemamodel.Database, role, databasePath string) map[string]bool {
	held := make(map[string]bool)
	for _, grant := range db.Grants {
		if grant.Role != role {
			continue
		}
		object, kind := grantTarget(databasePath, grant)
		if object == "" {
			continue
		}
		for _, privilege := range normalizedPrivileges(grant.Privileges) {
			held[privilege+" ON "+kind+" "+object] = true
		}
	}
	return held
}

// privilegesOfRole is the sorted privilege list for a finding's detail.
func privilegesOfRole(db *schemamodel.Database, role, databasePath string) []string {
	return sortedKeys(privilegeSetOfRole(db, role, databasePath))
}

// overlap returns the shared members and their share of the smaller set. Two
// empty sets overlap in nothing rather than in everything.
func overlap(left, right map[string]bool) ([]string, float64) {
	smaller, larger := left, right
	if len(right) < len(left) {
		smaller, larger = right, left
	}
	if len(smaller) == 0 {
		return make([]string, 0), 0
	}
	shared := make(map[string]bool, len(smaller))
	for member := range smaller {
		if larger[member] {
			shared[member] = true
		}
	}
	return sortedKeys(shared), float64(len(shared)) / float64(len(smaller))
}

// setOf turns a keyed map into a set, so sortedKeys can order its keys.
func setOf(byMember map[string][]string) map[string]bool {
	keys := make(map[string]bool, len(byMember))
	for key := range byMember {
		keys[key] = true
	}
	return keys
}

// grantTarget names what a grant is on, and the kind of that object. A grant
// on the database itself is named by the path the read found it at, or by its
// kind where the description came from no read.
//
// The name keeps its bytes. A read holds " public" and public as two schemas,
// and a schema frontend removes the space an author typed before the name gets
// here. Trimmed, a finding on " public" would name public.
func grantTarget(databasePath string, grant schemamodel.Grant) (name, kind string) {
	switch {
	case grant.OnDatabase:
		if databasePath != "" {
			return databasePath, "database"
		}
		return "database", "database"
	case strings.TrimSpace(grant.OnTable) != "":
		return grant.OnTable, "table"
	case strings.TrimSpace(grant.OnSchema) != "":
		return grant.OnSchema, "schema"
	case strings.TrimSpace(grant.OnSequence) != "":
		return grant.OnSequence, "sequence"
	case strings.TrimSpace(grant.OnRoutine) != "":
		// TargetKey keeps the routine kind and overload signature together.
		routineKind, signature, _ := strings.Cut(grant.TargetKey(), " ")
		return signature, strings.ToLower(routineKind)
	case strings.TrimSpace(grant.OnObject) != "":
		return grant.OnObject, strings.ToLower(strings.Join(strings.Fields(grant.ObjectKind), " "))
	default:
		return "", ""
	}
}

// normalizedPrivileges upper-cases and sorts privilege names, so two schemas
// that spell the same grant differently produce the same finding.
func normalizedPrivileges(privileges []string) []string {
	seen := make(map[string]bool, len(privileges))
	for _, privilege := range privileges {
		trimmed := strings.ToUpper(strings.TrimSpace(privilege))
		if trimmed != "" {
			seen[trimmed] = true
		}
	}
	return sortedKeys(seen)
}

// sortedKeys returns the set's members in a stable order.
func sortedKeys(set map[string]bool) []string {
	keys := make([]string, 0, len(set))
	for key := range set {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

// tableNames returns the table keys in a stable order, so the findings do not
// depend on map iteration.
func tableNames(set map[string]map[string]bool) []string {
	keys := make([]string, 0, len(set))
	for key := range set {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

// summarize counts findings by severity.
func summarize(findings []Finding) Summary {
	var summary Summary
	for _, finding := range findings {
		switch finding.Severity {
		case risk.Error:
			summary.Error++
		case risk.Warning:
			summary.Warning++
		default:
			summary.Info++
		}
	}
	return summary
}

// grantSubjects keeps the spelling used by the schema and its diagram.
type grantSubjects map[string]Subject

func grantRelations(db *schemamodel.Database, defaultSchema string) grantSubjects {
	subjects := make(grantSubjects, len(db.Tables)+len(db.Views))
	for _, table := range db.Tables {
		name := table.QualifiedName()
		subjects[relationKey(name, defaultSchema)] = Subject{Kind: "table", Name: name}
	}
	for _, view := range db.Views {
		subjects[relationKey(view.Name, defaultSchema)] = Subject{Kind: "view", Name: view.Name}
	}
	for _, view := range db.MaterializedViews {
		subjects[relationKey(view.Name, defaultSchema)] = Subject{Kind: "view", Name: view.Name}
	}
	return subjects
}

func (set grantSubjects) subject(name, defaultSchema string) Subject {
	if subject, found := set[relationKey(name, defaultSchema)]; found {
		return subject
	}
	return Subject{Kind: "table", Name: name}
}
