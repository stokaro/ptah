package schemasecurity_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/platform/capability"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/feature/pgpolicy"
	"ptah.run/feature/synonym"
	"ptah.run/internal/schemasecurity"
	"ptah.run/migration/risk"
)

// TestAnalyze_EachRuleHasACaseWhereItDoesNotFire pairs every rule with a schema
// that trips it and one that deliberately does not.
//
// An analyzer with no negative case is indistinguishable from one that always
// fires, and the always-firing version passes every test written only from the
// positive side (stokaro/ptah#1035).
func TestAnalyze_EachRuleHasACaseWhereItDoesNotFire(t *testing.T) {
	tests := []struct {
		name     string
		dialect  string
		database *schemamodel.Database
		// memberships is what the caller read; nil means it read none, which
		// is a different answer from an empty slice.
		memberships []schemasecurity.RoleMembership
		// owners is what the caller read about object ownership.
		owners []schemasecurity.ObjectOwner
		// revokes are the privileges owners revoked from themselves.
		revokes []schemasecurity.OwnerRevoke
		// reach is what the reach rules measure; nil means the caller could
		// not establish it.
		reach *schemasecurity.Reach
		// wantCodes are the finding codes, in the order Analyze sorts them.
		wantCodes []string
		// wantSkipped are the rules SkippedRules names.
		wantSkipped []string
	}{
		{
			name:    "a grant to PUBLIC is reported",
			dialect: "postgres",
			database: &schemamodel.Database{
				Grants: []schemamodel.Grant{
					{Role: "PUBLIC", Privileges: []string{"SELECT"}, OnTable: "users"},
				},
				RLSEnabledTables: []schemamodel.RLSEnabledTable{{Table: "users"}},
			},
			wantCodes:   []string{"PRV03"},
			wantSkipped: []string{"OWN01", "OWN02", "ROL01", "ROL03", "ROL04", "roles/read-reach", "roles/write-reach"},
		},
		{
			name:    "the same grant to a named role is not",
			dialect: "postgres",
			database: &schemamodel.Database{
				Grants: []schemamodel.Grant{
					{Role: "app_user", Privileges: []string{"SELECT"}, OnTable: "users"},
				},
				RLSEnabledTables: []schemamodel.RLSEnabledTable{{Table: "users"}},
			},
			wantCodes:   make([]string, 0),
			wantSkipped: []string{"OWN01", "OWN02", "ROL01", "ROL03", "ROL04", "roles/read-reach", "roles/write-reach"},
		},
		{
			name:    "a SECURITY DEFINER routine is reported",
			dialect: "postgres",
			database: &schemamodel.Database{
				Functions: []schemamodel.Function{
					{Name: "set_tenant", Security: "DEFINER", Language: "plpgsql"},
				},
			},
			wantCodes:   []string{"PRV02"},
			wantSkipped: []string{"OWN01", "OWN02", "ROL01", "ROL03", "ROL04", "roles/read-reach", "roles/write-reach"},
		},
		{
			name:    "a SECURITY INVOKER routine is not",
			dialect: "postgres",
			database: &schemamodel.Database{
				Functions: []schemamodel.Function{
					{Name: "set_tenant", Security: "INVOKER", Language: "plpgsql"},
				},
			},
			wantCodes:   make([]string, 0),
			wantSkipped: []string{"OWN01", "OWN02", "ROL01", "ROL03", "ROL04", "roles/read-reach", "roles/write-reach"},
		},
		{
			name:    "a granted table with no row-level security is reported",
			dialect: "postgres",
			database: &schemamodel.Database{
				Grants: []schemamodel.Grant{
					{Role: "app_user", Privileges: []string{"SELECT"}, OnTable: "users"},
				},
			},
			wantCodes:   []string{"PRV01"},
			wantSkipped: []string{"OWN01", "OWN02", "ROL01", "ROL03", "ROL04", "roles/read-reach", "roles/write-reach"},
		},
		{
			name:    "the same table with the row-security owner's switch on is not",
			dialect: "postgres",
			database: &schemamodel.Database{
				Tables: []schemamodel.Table{{Name: "users", Facets: must.Must(schemaext.NewFacets(&pgpolicy.DesiredTableState{Enabled: true}))}},
				Grants: []schemamodel.Grant{
					{Role: "app_user", Privileges: []string{"SELECT"}, OnTable: "users"},
				},
			},
			wantCodes:   make([]string, 0),
			wantSkipped: []string{"OWN01", "OWN02", "ROL01", "ROL03", "ROL04", "roles/read-reach", "roles/write-reach"},
		},
		{
			name:    "the same table with the row-security owner's switch off is reported",
			dialect: "postgres",
			database: &schemamodel.Database{
				Tables: []schemamodel.Table{{Name: "users", Facets: must.Must(schemaext.NewFacets(&pgpolicy.DesiredTableState{Forced: true}))}},
				Grants: []schemamodel.Grant{
					{Role: "app_user", Privileges: []string{"SELECT"}, OnTable: "users"},
				},
			},
			wantCodes:   []string{"PRV01"},
			wantSkipped: []string{"OWN01", "OWN02", "ROL01", "ROL03", "ROL04", "roles/read-reach", "roles/write-reach"},
		},
		{
			name:    "the same table with row-level security enabled is not",
			dialect: "postgres",
			database: &schemamodel.Database{
				Grants: []schemamodel.Grant{
					{Role: "app_user", Privileges: []string{"SELECT"}, OnTable: "users"},
				},
				RLSEnabledTables: []schemamodel.RLSEnabledTable{{Table: "users"}},
			},
			wantCodes:   make([]string, 0),
			wantSkipped: []string{"OWN01", "OWN02", "ROL01", "ROL03", "ROL04", "roles/read-reach", "roles/write-reach"},
		},
		{
			// The rule cannot be answered where the target has no such
			// concept, and reporting every granted table there would be noise
			// dressed as a finding.
			name:    "the row-level rule does not run where the target has no row-level security",
			dialect: "mysql",
			database: &schemamodel.Database{
				Grants: []schemamodel.Grant{
					{Role: "app_user", Privileges: []string{"SELECT"}, OnTable: "users"},
				},
			},
			wantCodes:   make([]string, 0),
			wantSkipped: []string{"PRV01", "OWN01", "OWN02", "ROL01", "ROL03", "ROL04", "roles/read-reach", "roles/write-reach"},
		},
		{
			// PostgreSQL creates this grant in every database; a rule that
			// fires on every database is one a reader learns to skip.
			name:    "the shipped USAGE on schema public to PUBLIC is not a finding",
			dialect: "postgres",
			database: &schemamodel.Database{
				Grants: []schemamodel.Grant{
					{Role: "PUBLIC", Privileges: []string{"USAGE"}, OnSchema: "public"},
				},
			},
			wantCodes:   make([]string, 0),
			wantSkipped: []string{"OWN01", "OWN02", "ROL01", "ROL03", "ROL04", "roles/read-reach", "roles/write-reach"},
		},
		{
			// " public" is another schema, and PostgreSQL ships nothing on it,
			// so USAGE on it is a grant an author wrote.
			name:    "USAGE on the schema \" public\" to PUBLIC is",
			dialect: "postgres",
			database: &schemamodel.Database{
				Grants: []schemamodel.Grant{
					{Role: "PUBLIC", Privileges: []string{"USAGE"}, OnSchema: " public"},
				},
			},
			wantCodes:   []string{"PRV03"},
			wantSkipped: []string{"OWN01", "OWN02", "ROL01", "ROL03", "ROL04", "roles/read-reach", "roles/write-reach"},
		},
		{
			// CREATE SCHEMA "PUBLIC" makes another schema, and PostgreSQL
			// ships nothing on it either.
			name:    "USAGE on the schema \"PUBLIC\" to PUBLIC is",
			dialect: "postgres",
			database: &schemamodel.Database{
				Grants: []schemamodel.Grant{
					{Role: "PUBLIC", Privileges: []string{"USAGE"}, OnSchema: "PUBLIC"},
				},
			},
			wantCodes:   []string{"PRV03"},
			wantSkipped: []string{"OWN01", "OWN02", "ROL01", "ROL03", "ROL04", "roles/read-reach", "roles/write-reach"},
		},
		{
			// CREATE was revoked from PUBLIC by default in PostgreSQL 15, so a
			// database that grants it is stating something.
			name:    "CREATE on the same schema to PUBLIC is",
			dialect: "postgres",
			database: &schemamodel.Database{
				Grants: []schemamodel.Grant{
					{Role: "PUBLIC", Privileges: []string{"USAGE", "CREATE"}, OnSchema: "public"},
				},
			},
			wantCodes:   []string{"PRV03"},
			wantSkipped: []string{"OWN01", "OWN02", "ROL01", "ROL03", "ROL04", "roles/read-reach", "roles/write-reach"},
		},
		{
			name:    "a role nobody holds and that cannot log in is reported",
			dialect: "postgres",
			database: &schemamodel.Database{
				Roles: []schemamodel.Role{{Name: "reporting", Login: false}},
			},
			memberships: make([]schemasecurity.RoleMembership, 0),
			wantCodes:   []string{"ROL04"},
			wantSkipped: []string{"OWN01", "OWN02", "ROL01", "roles/read-reach", "roles/write-reach"},
		},
		{
			name:    "the same role with a member is not",
			dialect: "postgres",
			database: &schemamodel.Database{
				Roles: []schemamodel.Role{{Name: "reporting", Login: false}, {Name: "alice", Login: true}},
			},
			memberships: []schemasecurity.RoleMembership{{Role: "reporting", Member: "alice"}},
			wantCodes:   make([]string, 0),
			wantSkipped: []string{"OWN01", "OWN02", "ROL01", "roles/read-reach", "roles/write-reach"},
		},
		{
			// A login role is its own principal. Reporting every application
			// account would bury the rule that matters.
			name:    "a login role with no members is not reported",
			dialect: "postgres",
			database: &schemamodel.Database{
				Roles: []schemamodel.Role{{Name: "app_user", Login: true}},
			},
			memberships: make([]schemasecurity.RoleMembership, 0),
			wantCodes:   make([]string, 0),
			wantSkipped: []string{"OWN01", "OWN02", "ROL01", "roles/read-reach", "roles/write-reach"},
		},
		{
			name:    "two roles held by one member that grant the same privileges are reported",
			dialect: "postgres",
			database: &schemamodel.Database{
				Roles: []schemamodel.Role{
					{Name: "reader", Login: false},
					{Name: "analyst", Login: false},
					{Name: "alice", Login: true},
				},
				Grants: []schemamodel.Grant{
					{Role: "reader", Privileges: []string{"SELECT"}, OnTable: "users"},
					{Role: "reader", Privileges: []string{"SELECT"}, OnTable: "orders"},
					{Role: "analyst", Privileges: []string{"SELECT"}, OnTable: "users"},
					{Role: "analyst", Privileges: []string{"SELECT"}, OnTable: "orders"},
				},
				RLSEnabledTables: []schemamodel.RLSEnabledTable{{Table: "users"}, {Table: "orders"}},
			},
			memberships: []schemasecurity.RoleMembership{
				{Role: "reader", Member: "alice"},
				{Role: "analyst", Member: "alice"},
			},
			wantCodes:   []string{"ROL03"},
			wantSkipped: []string{"OWN01", "OWN02", "ROL01", "roles/read-reach", "roles/write-reach"},
		},
		{
			// One shared privilege out of two is a coincidence, not a
			// duplicate role: below the threshold, and nothing is reported.
			name:    "two roles that mostly differ are not",
			dialect: "postgres",
			database: &schemamodel.Database{
				Roles: []schemamodel.Role{
					{Name: "reader", Login: false},
					{Name: "writer", Login: false},
					{Name: "alice", Login: true},
				},
				Grants: []schemamodel.Grant{
					{Role: "reader", Privileges: []string{"SELECT"}, OnTable: "users"},
					{Role: "reader", Privileges: []string{"SELECT"}, OnTable: "orders"},
					{Role: "writer", Privileges: []string{"SELECT"}, OnTable: "users"},
					{Role: "writer", Privileges: []string{"INSERT", "UPDATE", "DELETE"}, OnTable: "audit"},
				},
				RLSEnabledTables: []schemamodel.RLSEnabledTable{
					{Table: "users"}, {Table: "orders"}, {Table: "audit"},
				},
			},
			memberships: []schemasecurity.RoleMembership{
				{Role: "reader", Member: "alice"},
				{Role: "writer", Member: "alice"},
			},
			wantCodes:   make([]string, 0),
			wantSkipped: []string{"OWN01", "OWN02", "ROL01", "roles/read-reach", "roles/write-reach"},
		},
		{
			// Measured on MariaDB 11.8: CREATE ROLE inserts an admin edge from
			// the creator, so counting it would make this rule unable to fire
			// on any MariaDB server.
			name:    "a role held only with admin option is still reported",
			dialect: "postgres",
			database: &schemamodel.Database{
				Roles: []schemamodel.Role{{Name: "reporting", Login: false}, {Name: "root", Login: true}},
			},
			memberships: []schemasecurity.RoleMembership{
				{Role: "reporting", Member: "root", AdminOption: true},
			},
			wantCodes:   []string{"ROL04"},
			wantSkipped: []string{"OWN01", "OWN02", "ROL01", "roles/read-reach", "roles/write-reach"},
		},
		{
			name:    "two roles held only with admin option are not an overlap",
			dialect: "postgres",
			database: &schemamodel.Database{
				Roles: []schemamodel.Role{
					{Name: "reader", Login: false},
					{Name: "analyst", Login: false},
					{Name: "root", Login: true},
					{Name: "alice", Login: true},
				},
				Grants: []schemamodel.Grant{
					{Role: "reader", Privileges: []string{"SELECT"}, OnTable: "users"},
					{Role: "reader", Privileges: []string{"SELECT"}, OnTable: "orders"},
					{Role: "analyst", Privileges: []string{"SELECT"}, OnTable: "users"},
					{Role: "analyst", Privileges: []string{"SELECT"}, OnTable: "orders"},
				},
				RLSEnabledTables: []schemamodel.RLSEnabledTable{{Table: "users"}, {Table: "orders"}},
			},
			memberships: []schemasecurity.RoleMembership{
				{Role: "reader", Member: "root", AdminOption: true},
				{Role: "analyst", Member: "root", AdminOption: true},
				{Role: "reader", Member: "alice"},
				{Role: "analyst", Member: "alice"},
			},
			// alice only: root holds both roles with admin option, which is the
			// right to grant them rather than evidence anybody uses them.
			wantCodes:   []string{"ROL03"},
			wantSkipped: []string{"OWN01", "OWN02", "ROL01", "roles/read-reach", "roles/write-reach"},
		},
		{
			name:     "objects owned by a login role are reported once for that role",
			dialect:  "postgres",
			database: &schemamodel.Database{},
			owners: []schemasecurity.ObjectOwner{
				{Kind: "table", Name: "users", Owner: "app_user", OwnerCanLogin: new(true)},
				{Kind: "table", Name: "orders", Owner: "app_user", OwnerCanLogin: new(true)},
				{Kind: "schema", Name: "public", Owner: "app_user", OwnerCanLogin: new(true)},
			},
			// One finding, not three: the rule is about the owner, and a row
			// per object would bury every other finding on a real schema.
			wantCodes:   []string{"OWN01"},
			wantSkipped: []string{"ROL01", "ROL03", "ROL04", "roles/read-reach", "roles/write-reach"},
		},
		{
			name:     "the same objects owned by a role that cannot log in are not",
			dialect:  "postgres",
			database: &schemamodel.Database{},
			owners: []schemasecurity.ObjectOwner{
				{Kind: "table", Name: "users", Owner: "app_owner", OwnerCanLogin: new(false)},
				{Kind: "schema", Name: "public", Owner: "app_owner", OwnerCanLogin: new(false)},
			},
			wantCodes:   make([]string, 0),
			wantSkipped: []string{"ROL01", "ROL03", "ROL04", "roles/read-reach", "roles/write-reach"},
		},
		{
			// An owner whose login state the read did not establish cannot be
			// classified. Guessing that it can log in would report every object
			// of every database read by a restricted account, and guessing that
			// it cannot would hide the finding, so the rule names it as not
			// checked instead.
			name:     "an owner of unknown login state is not reported",
			dialect:  "postgres",
			database: &schemamodel.Database{},
			owners: []schemasecurity.ObjectOwner{
				{Kind: "table", Name: "users", Owner: "postgres"},
			},
			wantCodes:   make([]string, 0),
			wantSkipped: []string{"OWN01", "ROL01", "ROL03", "ROL04", "roles/read-reach", "roles/write-reach"},
		},
		{
			// The read reports the owner's direct ACL entry: a privilege the
			// owner revoked from itself is missing, whatever it reaches through
			// PUBLIC or a group, and one finding names every privilege it lacks.
			name:     "an owner that revoked privileges from itself is reported once per object",
			dialect:  "postgres",
			database: &schemamodel.Database{},
			owners:   []schemasecurity.ObjectOwner{{Kind: "table", Name: "public.orders", Owner: "app_owner", OwnerCanLogin: new(false)}},
			revokes: []schemasecurity.OwnerRevoke{
				{Kind: "table", Name: "public.orders", Owner: "app_owner", Privilege: "INSERT"},
				{Kind: "table", Name: "public.orders", Owner: "app_owner", Privilege: "DELETE"},
			},
			wantCodes:   []string{"OWN02"},
			wantSkipped: []string{"ROL01", "ROL03", "ROL04", "roles/read-reach", "roles/write-reach"},
		},
		{
			name:        "an owner that holds every default privilege is not",
			dialect:     "postgres",
			database:    &schemamodel.Database{},
			owners:      []schemasecurity.ObjectOwner{{Kind: "table", Name: "public.orders", Owner: "app_owner", OwnerCanLogin: new(false)}},
			revokes:     make([]schemasecurity.OwnerRevoke, 0),
			wantCodes:   make([]string, 0),
			wantSkipped: []string{"ROL01", "ROL03", "ROL04", "roles/read-reach", "roles/write-reach"},
		},
		{
			name:     "a role that reads most relations is reported",
			dialect:  "postgres",
			database: &schemamodel.Database{},
			owners:   make([]schemasecurity.ObjectOwner, 0),
			revokes:  make([]schemasecurity.OwnerRevoke, 0),
			reach: &schemasecurity.Reach{
				Relations: []schemasecurity.ReachRelation{{Name: "a"}, {Name: "b"}, {Name: "c"}},
				Grants: []schemasecurity.ReachGrant{
					{Role: "app", Relation: schemasecurity.ReachRelation{Name: "a"}, Read: true},
					{Role: "app", Relation: schemasecurity.ReachRelation{Name: "b"}, Read: true},
				},
				Principals:  []schemasecurity.ReachPrincipal{{Name: "app"}},
				WarnPercent: 50, ErrorPercent: 75,
			},
			wantCodes:   []string{"roles/read-reach"},
			wantSkipped: []string{"ROL01", "ROL03", "ROL04"},
		},
		{
			name:     "a role that reads half of them is not",
			dialect:  "postgres",
			database: &schemamodel.Database{},
			owners:   make([]schemasecurity.ObjectOwner, 0),
			revokes:  make([]schemasecurity.OwnerRevoke, 0),
			reach: &schemasecurity.Reach{
				Relations: []schemasecurity.ReachRelation{{Name: "a"}, {Name: "b"}},
				Grants: []schemasecurity.ReachGrant{
					{Role: "app", Relation: schemasecurity.ReachRelation{Name: "a"}, Read: true},
				},
				Principals:  []schemasecurity.ReachPrincipal{{Name: "app"}},
				WarnPercent: 50, ErrorPercent: 75,
			},
			wantCodes:   make([]string, 0),
			wantSkipped: []string{"ROL01", "ROL03", "ROL04"},
		},
		{
			name:        "an empty schema reports nothing",
			dialect:     "postgres",
			database:    &schemamodel.Database{},
			wantCodes:   make([]string, 0),
			wantSkipped: []string{"OWN01", "OWN02", "ROL01", "ROL03", "ROL04", "roles/read-reach", "roles/write-reach"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			report := schemasecurity.Analyze(test.database, schemasecurity.Options{
				Capabilities:    capability.ForDialect(test.dialect),
				RoleMemberships: test.memberships,
				ObjectOwners:    test.owners,
				OwnerRevokes:    test.revokes,
				Reach:           test.reach,
			})

			codes := make([]string, 0, len(report.Findings))
			for _, finding := range report.Findings {
				codes = append(codes, finding.Code)
				// A finding nobody can act on is a complaint, so this is
				// asserted for every rule rather than for the one under test.
				c.Assert(finding.Suggestion, qt.Not(qt.Equals), "")
				c.Assert(finding.Subject.Name, qt.Not(qt.Equals), "")
			}
			c.Assert(codes, qt.DeepEquals, test.wantCodes)

			skipped := make([]string, 0, len(report.SkippedRules))
			for _, rule := range report.SkippedRules {
				skipped = append(skipped, rule.Code)
				c.Assert(rule.Reason, qt.Not(qt.Equals), "")
			}
			c.Assert(skipped, qt.DeepEquals, test.wantSkipped)
		})
	}
}

// TestAnalyze_OwnersOfUnknownLoginStateAreNamedAsNotChecked reads a database
// where one owner can log in and the read did not establish whether two others
// can, as on YDB, whose system subjects are not in .sys/auth_users. The rule
// still reports the owner it can answer for, and names the others under the
// skipped rules once each, rather than taking them for roles that cannot log
// in.
func TestAnalyze_OwnersOfUnknownLoginStateAreNamedAsNotChecked(t *testing.T) {
	c := qt.New(t)

	report := schemasecurity.Analyze(&schemamodel.Database{}, schemasecurity.Options{
		ObjectOwners: []schemasecurity.ObjectOwner{
			{Kind: "database", Owner: "root", OwnerCanLogin: new(true)},
			{Kind: "schema", Name: "shop", Owner: "root@builtin"},
			{Kind: "schema", Name: "audit", Owner: "root@builtin"},
			{Kind: "resource pool", Name: "default", Owner: "metadata@system"},
			{Kind: "table", Name: "orders", Owner: "store", OwnerCanLogin: new(false)},
		},
		RoleMemberships: make([]schemasecurity.RoleMembership, 0),
		RoleObjectUsage: make([]schemasecurity.RoleObjectUsage, 0),
		Reach:           &schemasecurity.Reach{},
	})

	c.Assert(report.Findings, qt.HasLen, 1)
	c.Assert(report.Findings[0].Code, qt.Equals, "OWN01")
	c.Assert(report.Findings[0].Subject, qt.Equals, schemasecurity.Subject{Kind: "role", Name: "root"})
	c.Assert(report.SkippedRules, qt.DeepEquals, []schemasecurity.SkippedRule{
		{Code: "PRV01", Reason: "the target does not model row-level security"},
		{Code: "OWN01", Reason: "the read did not establish whether metadata@system, root@builtin can log in, " +
			"so the objects they own were not checked"},
	})
}

// TestAnalyze_FindingsCarryTheValuesTheirSuggestionNames pins the structured
// half.
//
// The suggestion for these rules names the very values here -- which
// privileges, which roles -- so a message alone would leave a consumer parsing
// prose to act on a finding.
func TestAnalyze_FindingsCarryTheValuesTheirSuggestionNames(t *testing.T) {
	c := qt.New(t)
	database := &schemamodel.Database{
		Grants: []schemamodel.Grant{
			{Role: "public", Privileges: []string{"select", " insert "}, OnTable: "users"},
			{Role: "reporting", Privileges: []string{"SELECT"}, OnTable: "users"},
		},
		Functions: []schemamodel.Function{{Name: "set_tenant", Security: "definer", Language: "plpgsql"}},
	}

	report := schemasecurity.Analyze(database, schemasecurity.Options{Capabilities: capability.ForDialect("postgres")})

	byCode := make(map[string]schemasecurity.Finding, len(report.Findings))
	for _, finding := range report.Findings {
		byCode[finding.Code] = finding
	}

	// Privileges are normalized, so two spellings of one grant produce one
	// finding rather than two that look different.
	c.Assert(byCode["PRV03"].Detail.Privileges, qt.DeepEquals, []string{"INSERT", "SELECT"})
	c.Assert(byCode["PRV03"].Severity, qt.Equals, risk.Warning)
	// The row-level finding names every role that reaches the table, which is
	// what its suggestion asks the reader to decide about.
	c.Assert(byCode["PRV01"].Detail.Roles, qt.DeepEquals, []string{"public", "reporting"})
	c.Assert(byCode["PRV01"].Severity, qt.Equals, risk.Info)
	// The routine finding carries the language, because what a definer body can
	// be redirected by depends on it.
	c.Assert(byCode["PRV02"].Detail.Language, qt.Equals, "plpgsql")
	c.Assert(byCode["PRV02"].Severity, qt.Equals, risk.Info)

	c.Assert(report.Summary, qt.DeepEquals, schemasecurity.Summary{Info: 2, Warning: 1})
}

// TestAnalyze_OrdersFindingsSoTwoRunsAgreeIsTheDiffableProperty pins the sort.
//
// Two runs over an unchanged schema have to produce identical output, or a diff
// of two reports says something changed when a map iterated differently.
func TestAnalyze_OrdersFindingsSoTwoRunsAgreeIsTheDiffableProperty(t *testing.T) {
	c := qt.New(t)
	database := &schemamodel.Database{
		Grants: []schemamodel.Grant{
			{Role: "PUBLIC", Privileges: []string{"SELECT"}, OnTable: "orders"},
			{Role: "PUBLIC", Privileges: []string{"SELECT"}, OnTable: "accounts"},
			{Role: "app_user", Privileges: []string{"SELECT"}, OnTable: "invoices"},
		},
	}

	report := schemasecurity.Analyze(database, schemasecurity.Options{Capabilities: capability.ForDialect("postgres")})

	subjects := make([]string, 0, len(report.Findings))
	for _, finding := range report.Findings {
		subjects = append(subjects, finding.Code+" "+finding.Subject.Name)
	}
	c.Assert(subjects, qt.DeepEquals, []string{
		"PRV01 accounts", "PRV01 invoices", "PRV01 orders", "PRV03 accounts", "PRV03 orders",
	})
}

// OWN02 names the object, its owner and every privilege the owner lacks,
// sorted, as the warning the operator acts on (stokaro/ptah#5765).
func TestAnalyze_OwnerMissingDefaultPrivilegesNamesWhatItLacks(t *testing.T) {
	c := qt.New(t)

	report := schemasecurity.Analyze(&schemamodel.Database{}, schemasecurity.Options{
		Capabilities: capability.ForDialect("postgres"),
		ObjectOwners: []schemasecurity.ObjectOwner{{Kind: "table", Name: "public.orders", Owner: "app_owner", OwnerCanLogin: new(false)}},
		OwnerRevokes: []schemasecurity.OwnerRevoke{
			{Kind: "table", Name: "public.orders", Owner: "app_owner", Privilege: "UPDATE"},
			{Kind: "table", Name: "public.orders", Owner: "app_owner", Privilege: "delete"},
			{Kind: "table", Name: "public.orders", Owner: "app_owner", Privilege: "INSERT"},
		},
	})

	c.Assert(report.Findings, qt.HasLen, 1)
	finding := report.Findings[0]
	c.Assert(finding.Code, qt.Equals, "OWN02")
	c.Assert(finding.Severity, qt.Equals, risk.Warning)
	c.Assert(finding.Subject, qt.Equals, schemasecurity.Subject{Kind: "table", Name: "public.orders"})
	c.Assert(finding.Message, qt.Equals, "owner app_owner of table public.orders lacks DELETE, INSERT, UPDATE, which PostgreSQL gives an owner by default")
	c.Assert(finding.Detail.Privileges, qt.DeepEquals, []string{"DELETE", "INSERT", "UPDATE"})
	c.Assert(finding.Detail.Roles, qt.DeepEquals, []string{"app_owner"})
}

// A finding names the object its grant is on with the bytes the read gave:
// " public" and public are two schemas, and the finding on the first names it.
func TestAnalyze_NamesTheSchemaAGrantIsOnWithItsSpace(t *testing.T) {
	c := qt.New(t)
	database := &schemamodel.Database{
		Grants: []schemamodel.Grant{{Role: "PUBLIC", Privileges: []string{"USAGE"}, OnSchema: " public"}},
	}

	report := schemasecurity.Analyze(database, schemasecurity.Options{Capabilities: capability.ForDialect("postgres")})

	c.Assert(report.Findings, qt.HasLen, 1)
	c.Assert(report.Findings[0].Code, qt.Equals, "PRV03")
	c.Assert(report.Findings[0].Subject, qt.Equals, schemasecurity.Subject{Kind: "schema", Name: " public"})
}

// TestAnalyze_ARoleNamedPUBLICHoldsItsOwnGrants reads a grant to PUBLIC where
// PUBLIC names a role, as MySQL lets CREATE ROLE PUBLIC make one: the grant is
// that role's alone, so PRV03, which reports what every account holds, says
// nothing about it. The control is the same grant where PUBLIC is every
// account's grantee.
func TestAnalyze_ARoleNamedPUBLICHoldsItsOwnGrants(t *testing.T) {
	tests := []struct {
		name         string
		publicIsRole bool
		wantPRV03    bool
	}{
		{name: "PUBLIC is a role", publicIsRole: true, wantPRV03: false},
		{name: "control: PUBLIC is every account", publicIsRole: false, wantPRV03: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			report := schemasecurity.Analyze(&schemamodel.Database{
				Grants: []schemamodel.Grant{{Role: "PUBLIC", Privileges: []string{"SELECT"}, OnTable: "orders"}},
			}, schemasecurity.Options{PublicIsRole: test.publicIsRole})

			c.Assert(slices.Contains(codes(report), "PRV03"), qt.Equals, test.wantPRV03)
		})
	}
}

// Row-level security is a property of a table, so PRV01 leaves out a grant
// on a routine, a sequence or a synonym. SQL Server names such an object in a
// grant with no kind, `GRANT EXECUTE ON dbo.p`, and its grants carry it in
// OnTable. A routine keeps its schema in its name, and a read of SQL Server
// names one of dbo, the default schema, without it while the grant names dbo.
// A finding identifies a table by its declared name so it matches a diagram node.
// A name a table or a view holds as well as a routine, as PostgreSQL allows,
// is the relation, and a grant on a name no such object holds is reported.
func TestAnalyze_GrantedTablesLeaveOtherObjectsOut_HappyPath(t *testing.T) {
	rows := []struct {
		name, dialect, defaultSchema string
		database                     *schemamodel.Database
		wantSubjects                 []string
	}{
		{
			name: "a procedure a read converts", dialect: "sqlserver", defaultSchema: "dbo",
			database: &schemamodel.Database{
				Tables:    []schemamodel.Table{{Name: "t"}},
				Functions: []schemamodel.Function{{Name: "p", Kind: schemamodel.FunctionKindProcedure}},
				Grants: []schemamodel.Grant{
					{Role: "app", Privileges: []string{"EXECUTE"}, OnTable: "dbo.p"},
					{Role: "app", Privileges: []string{"SELECT"}, OnTable: "dbo.t"},
				},
			},
			wantSubjects: []string{"t"},
		},
		{
			name: "a sequence a read converts", dialect: "sqlserver", defaultSchema: "dbo",
			database: &schemamodel.Database{
				Tables:    []schemamodel.Table{{Name: "t"}},
				Sequences: []schemamodel.Sequence{{Schema: "dbo", Name: "order_seq"}},
				Grants: []schemamodel.Grant{
					{Role: "app", Privileges: []string{"UPDATE"}, OnTable: "dbo.order_seq"},
					{Role: "app", Privileges: []string{"SELECT"}, OnTable: "dbo.t"},
				},
			},
			wantSubjects: []string{"t"},
		},
		{
			name: "a synonym a read converts", dialect: "sqlserver", defaultSchema: "dbo",
			database: &schemamodel.Database{
				FeatureObjects: must.Must(schemaext.NewObjects(synonym.DesiredObject(synonym.DesiredSynonym{
					Synonym: synonym.Synonym{Schema: "dbo", Name: "syn", Target: "dbo.t"},
				}))),
				Grants: []schemamodel.Grant{{Role: "app", Privileges: []string{"SELECT"}, OnTable: "dbo.syn"}},
			},
			wantSubjects: make([]string, 0),
		},
		{
			name: "a sequence a schema file declares without a schema", dialect: "sqlserver", defaultSchema: "dbo",
			database: &schemamodel.Database{
				Sequences: []schemamodel.Sequence{{Name: "order_seq"}},
				Grants:    []schemamodel.Grant{{Role: "app", Privileges: []string{"UPDATE"}, OnTable: "dbo.order_seq"}},
			},
			wantSubjects: make([]string, 0),
		},
		{
			name: "a procedure of another schema", dialect: "sqlserver", defaultSchema: "dbo",
			database: &schemamodel.Database{
				Functions: []schemamodel.Function{{Name: "app.p", Kind: schemamodel.FunctionKindProcedure}},
				Grants:    []schemamodel.Grant{{Role: "app", Privileges: []string{"EXECUTE"}, OnTable: "app.p"}},
			},
			wantSubjects: make([]string, 0),
		},
		{
			name: "a table of another schema beside a routine of dbo", dialect: "sqlserver", defaultSchema: "dbo",
			database: &schemamodel.Database{
				Tables:    []schemamodel.Table{{Schema: "app", Name: "p"}},
				Functions: []schemamodel.Function{{Name: "p", Kind: schemamodel.FunctionKindProcedure}},
				Grants:    []schemamodel.Grant{{Role: "app", Privileges: []string{"SELECT"}, OnTable: "app.p"}},
			},
			wantSubjects: []string{"app.p"},
		},
		{
			name: "a function a schema file declares", dialect: "sqlserver",
			database: &schemamodel.Database{
				Functions: []schemamodel.Function{{Name: "dbo.f"}},
				Grants:    []schemamodel.Grant{{Role: "app", Privileges: []string{"EXECUTE"}, OnTable: "dbo.f"}},
			},
			wantSubjects: make([]string, 0),
		},
		{
			name: "a name no routine holds", dialect: "sqlserver",
			database: &schemamodel.Database{
				Functions: []schemamodel.Function{{Name: "dbo.p", Kind: schemamodel.FunctionKindProcedure}},
				Grants:    []schemamodel.Grant{{Role: "app", Privileges: []string{"SELECT"}, OnTable: "dbo.q"}},
			},
			wantSubjects: []string{"dbo.q"},
		},
		{
			name: "a table and a routine of one name", dialect: "postgres",
			database: &schemamodel.Database{
				Tables:    []schemamodel.Table{{Name: "users"}},
				Functions: []schemamodel.Function{{Name: "users"}},
				Grants:    []schemamodel.Grant{{Role: "app", Privileges: []string{"SELECT"}, OnTable: "users"}},
			},
			wantSubjects: []string{"users"},
		},
		{
			name: "a view and a routine of one name", dialect: "postgres",
			database: &schemamodel.Database{
				Views:     []schemamodel.View{{Name: "report"}},
				Functions: []schemamodel.Function{{Name: "report"}},
				Grants:    []schemamodel.Grant{{Role: "app", Privileges: []string{"SELECT"}, OnTable: "report"}},
			},
			wantSubjects: []string{"report"},
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			report := schemasecurity.Analyze(row.database, schemasecurity.Options{
				Capabilities: capability.ForDialect(row.dialect), DefaultSchema: row.defaultSchema,
			})

			subjects := make([]string, 0, len(report.Findings))
			for _, finding := range report.Findings {
				subjects = append(subjects, finding.Code+" "+finding.Subject.Name)
			}
			want := make([]string, 0, len(row.wantSubjects))
			for _, subject := range row.wantSubjects {
				want = append(want, "PRV01 "+subject)
			}
			c.Assert(subjects, qt.DeepEquals, want)
		})
	}
}

func TestAnalyze_RoutineGrants(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Roles: []schemamodel.Role{{Name: "left"}, {Name: "right"}, {Name: "unused"}},
		Grants: []schemamodel.Grant{
			{Role: "PUBLIC", Privileges: []string{"EXECUTE"}, OnRoutine: "wipe", RoutineKind: "PROCEDURE"},
			{Role: "unused", Privileges: []string{"EXECUTE"}, OnRoutine: "app.copy", RoutineArguments: "integer"},
			{Role: "left", Privileges: []string{"EXECUTE"}, OnRoutine: "app.copy", RoutineArguments: "integer"},
			{Role: "left", Privileges: []string{"EXECUTE"}, OnRoutine: "app.copy", RoutineArguments: "text"},
			{Role: "right", Privileges: []string{"EXECUTE"}, OnRoutine: "app.copy", RoutineArguments: "integer"},
			{Role: "right", Privileges: []string{"EXECUTE"}, OnRoutine: "app.copy", RoutineArguments: "text"},
		},
	}
	report := schemasecurity.Analyze(db, schemasecurity.Options{
		RoleObjectUsage: []schemasecurity.RoleObjectUsage{
			{Role: "left", Kind: "function", Name: "app.copy(integer)"},
			{Role: "right", Kind: "function", Name: "app.copy(integer)"},
			{Role: "right", Kind: "function", Name: "app.copy(text)"},
			{Role: "unused", Kind: "function", Name: "app.copy(integer)"},
		},
		RoleMemberships: []schemasecurity.RoleMembership{{Role: "left", Member: "app"}, {Role: "right", Member: "app"}},
	})
	c.Assert(codes(report), qt.DeepEquals, []string{"PRV03", "ROL01", "ROL03", "ROL04"})
	c.Assert(report.Findings[0].Subject, qt.Equals, schemasecurity.Subject{Kind: "procedure", Name: "wipe()"})
	c.Assert(report.Findings[1].Subject, qt.Equals, schemasecurity.Subject{Kind: "function", Name: "app.copy(text)"})
	c.Assert(report.Findings[2].Detail.Privileges, qt.DeepEquals, []string{"EXECUTE ON function app.copy(integer)", "EXECUTE ON function app.copy(text)"})
	c.Assert(report.Findings[3].Detail.Privileges, qt.DeepEquals, []string{"EXECUTE ON function app.copy(integer)"})
}

func TestGrantFindingsDescribeTheRelationAndPrivileges(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Views:  []schemamodel.View{{Name: "v"}},
		Tables: []schemamodel.Table{{Name: "orders"}},
		Grants: []schemamodel.Grant{
			{Role: "PUBLIC", Privileges: []string{"SELECT"}, OnTable: "orders"},
			{Role: "PUBLIC", Privileges: []string{"DELETE", "SELECT"}, OnTable: "public.orders"},
			{Role: "writer", Privileges: []string{"DELETE", "TRUNCATE"}, OnTable: "logs"},
			{Role: "reader", Privileges: []string{"SELECT"}, OnTable: "v"},
		},
	}
	opts := schemasecurity.Options{Capabilities: capability.ForDialect("postgres"), DefaultSchema: "public"}
	report := schemasecurity.Analyze(db, opts)
	c.Assert(codes(report), qt.DeepEquals, []string{"PRV01", "PRV01", "PRV01", "PRV03"})
	c.Assert(report.Findings[0].Message, qt.Contains, "DELETE, TRUNCATE")
	c.Assert(report.Findings[0].Message, qt.Not(qt.Contains), "reads every row")
	c.Assert(report.Findings[2].Subject.Kind, qt.Equals, "view")
	c.Assert(report.Findings[2].Suggestion, qt.Contains, "underlying tables")
	c.Assert(report.Findings[3].Message, qt.Contains, "DELETE, SELECT")
	c.Assert(report.Findings[3].Detail.Privileges, qt.DeepEquals, []string{"DELETE", "SELECT"})

	db.RLSEnabledTables = []schemamodel.RLSEnabledTable{{Table: "orders"}}
	report = schemasecurity.Analyze(db, opts)
	c.Assert(codes(report), qt.DeepEquals, []string{"PRV01", "PRV01", "PRV03"})
	c.Assert(report.Findings[0].Subject.Name, qt.Equals, "logs")
	c.Assert(report.Findings[1].Subject.Name, qt.Equals, "v")
}
