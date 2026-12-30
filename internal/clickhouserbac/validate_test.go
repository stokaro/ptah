package clickhouserbac_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/clickhouserbac"
)

// clickHouseRole is a declaration the parser would produce for a bare
// `//ptah:schema:role name="..."` on a ClickHouse target: Inherit true, every
// other attribute absent. Building it here rather than writing a literal per
// row keeps the rows carrying only what varies, and keeps a row from passing
// because it forgot Inherit.
func clickHouseRole(name string) schemamodel.Role {
	return schemamodel.Role{Name: name, Inherit: true}
}

func TestValidateDeclared_HappyPath(t *testing.T) {
	tests := []struct {
		name            string
		roles           []schemamodel.Role
		grants          []schemamodel.Grant
		defaultDatabase string
	}{
		{
			name:  "a bare role",
			roles: []schemamodel.Role{clickHouseRole("reader")},
		},
		{
			// Inherit false is the Go zero value, so a Role built in code
			// carries it without anyone declaring it. Refusing on that signal
			// would refuse the common case; this row is what says so.
			name:  "a role built in code, with Inherit left at its zero value",
			roles: []schemamodel.Role{{Name: "reader"}},
		},
		{
			name:  "a role with a comment, which renders as a SQL comment line",
			roles: []schemamodel.Role{{Name: "reader", Inherit: true, Comment: "read-only access"}},
		},
		{
			name:   "a table grant",
			roles:  []schemamodel.Role{clickHouseRole("reader")},
			grants: []schemamodel.Grant{{Role: "reader", Privileges: []string{"SELECT"}, OnTable: "shop.orders"}},
		},
		{
			name:   "a database grant with the option",
			roles:  []schemamodel.Role{clickHouseRole("admin")},
			grants: []schemamodel.Grant{{Role: "admin", Privileges: []string{"SELECT", "INSERT"}, OnSchema: "shop", WithOption: true}},
		},
		{
			name:  "the same privilege on disjoint databases",
			roles: []schemamodel.Role{clickHouseRole("reader")},
			grants: []schemamodel.Grant{
				{Role: "reader", Privileges: []string{"SELECT"}, OnSchema: "shop"},
				{Role: "reader", Privileges: []string{"SELECT"}, OnSchema: "warehouse"},
			},
		},
		{
			name:  "different privileges on nested scopes, which the server keeps apart",
			roles: []schemamodel.Role{clickHouseRole("reader")},
			grants: []schemamodel.Grant{
				{Role: "reader", Privileges: []string{"SELECT"}, OnSchema: "shop"},
				{Role: "reader", Privileges: []string{"INSERT"}, OnTable: "shop.orders"},
			},
		},
		{
			// The privilege check refuses spellings the server rewrites, not
			// every group in the privilege tree. These four are groups, they
			// read back under their own names on both declared lines, and a
			// gate that refused them would remove grants that converge.
			name:  "group privileges the server stores as written",
			roles: []schemamodel.Role{clickHouseRole("writer")},
			grants: []schemamodel.Grant{
				{Role: "writer", Privileges: []string{"ALTER TABLE"}, OnTable: "shop.orders"},
				{Role: "writer", Privileges: []string{"ALTER COLUMN"}, OnTable: "shop.customers"},
				{Role: "writer", Privileges: []string{"ALTER VIEW"}, OnTable: "shop.summary"},
				{Role: "writer", Privileges: []string{"SYSTEM SENDS"}, OnSchema: "warehouse"},
			},
		},
		{
			// The scope half of the same rule: ALTER and SHOW are rewritten on
			// a table and stored as written on a database, so the database
			// spelling has to keep working.
			name:  "ALTER and SHOW on a database, where the server stores them as written",
			roles: []schemamodel.Role{clickHouseRole("writer")},
			grants: []schemamodel.Grant{
				{Role: "writer", Privileges: []string{"ALTER"}, OnSchema: "shop"},
				{Role: "writer", Privileges: []string{"SHOW"}, OnSchema: "warehouse"},
			},
		},
		{
			name:  "two roles may hold the same privilege on the same scope",
			roles: []schemamodel.Role{clickHouseRole("reader"), clickHouseRole("auditor")},
			grants: []schemamodel.Grant{
				{Role: "reader", Privileges: []string{"SELECT"}, OnSchema: "shop"},
				{Role: "auditor", Privileges: []string{"SELECT"}, OnSchema: "shop"},
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := clickhouserbac.ValidateDeclared(platform.ClickHouse, test.roles, test.grants, test.defaultDatabase)
			c.Assert(err, qt.IsNil)
		})
	}
}

func TestValidateDeclared_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		roles   []schemamodel.Role
		grants  []schemamodel.Grant
		wantErr string
	}{
		{
			name:    "a password",
			roles:   []schemamodel.Role{{Name: "reader", Inherit: true, Password: "hunter2"}},
			wantErr: `(?s).*role "reader" declares a password: ClickHouse roles carry no credentials.*`,
		},
		{
			name:    "login",
			roles:   []schemamodel.Role{{Name: "reader", Inherit: true, Login: true}},
			wantErr: `(?s).*role "reader" declares login: a ClickHouse role carries no attributes.*`,
		},
		{
			name:    "superuser",
			roles:   []schemamodel.Role{{Name: "reader", Inherit: true, Superuser: true}},
			wantErr: `(?s).*declares superuser.*`,
		},
		{
			name:    "createdb",
			roles:   []schemamodel.Role{{Name: "reader", Inherit: true, CreateDB: true}},
			wantErr: `(?s).*declares createdb.*`,
		},
		{
			name:    "createrole",
			roles:   []schemamodel.Role{{Name: "reader", Inherit: true, CreateRole: true}},
			wantErr: `(?s).*declares createrole.*`,
		},
		{
			name:    "replication",
			roles:   []schemamodel.Role{{Name: "reader", Inherit: true, Replication: true}},
			wantErr: `(?s).*declares replication.*`,
		},
		{
			name:    "the reserved principal",
			roles:   []schemamodel.Role{clickHouseRole("default")},
			wantErr: `(?s).*role "default" is a reserved ClickHouse principal.*`,
		},
		{
			name:    "ALL, which the server expands",
			roles:   []schemamodel.Role{clickHouseRole("reader")},
			grants:  []schemamodel.Grant{{Role: "reader", Privileges: []string{"ALL"}, OnSchema: "shop"}},
			wantErr: `(?s).*declares privilege "ALL" on shop\.\*: ClickHouse records it as every individual privilege on the target.*`,
		},
		{
			name:    "ALL PRIVILEGES",
			roles:   []schemamodel.Role{clickHouseRole("reader")},
			grants:  []schemamodel.Grant{{Role: "reader", Privileges: []string{"ALL PRIVILEGES"}, OnSchema: "shop"}},
			wantErr: `(?s).*records it as every individual privilege on the target.*`,
		},
		{
			name:    "NONE, which names no privilege",
			roles:   []schemamodel.Role{clickHouseRole("reader")},
			grants:  []schemamodel.Grant{{Role: "reader", Privileges: []string{"NONE"}, OnSchema: "shop"}},
			wantErr: `(?s).*declares privilege "NONE": it names no privilege; omit the grant instead.*`,
		},
		{
			// The server accepts this one and records nothing anywhere, so an
			// operator who declared it would be told the grant applied and
			// would hold no privilege. Refused at both scopes.
			name:    "SHOW FILESYSTEM CACHES, which the server records nowhere",
			roles:   []schemamodel.Role{clickHouseRole("reader")},
			grants:  []schemamodel.Grant{{Role: "reader", Privileges: []string{"SHOW FILESYSTEM CACHES"}, OnSchema: "shop"}},
			wantErr: `(?s).*ClickHouse records it as nothing at all.*`,
		},
		{
			name:    "CREATE, which the server expands at database scope",
			roles:   []schemamodel.Role{clickHouseRole("writer")},
			grants:  []schemamodel.Grant{{Role: "writer", Privileges: []string{"CREATE"}, OnSchema: "shop"}},
			wantErr: `(?s).*records it as CREATE DATABASE, CREATE TABLE, CREATE VIEW and CREATE DICTIONARY.*`,
		},
		{
			name:    "DROP, which the server expands at table scope too",
			roles:   []schemamodel.Role{clickHouseRole("writer")},
			grants:  []schemamodel.Grant{{Role: "writer", Privileges: []string{"DROP"}, OnTable: "shop.orders"}},
			wantErr: `(?s).*on shop\.orders: ClickHouse records it as DROP TABLE, DROP VIEW and DROP DICTIONARY.*`,
		},
		{
			// ALTER is the entry that proves the check reads the scope: it
			// round-trips on a database and is rewritten on a table. The happy
			// path holds the database half.
			name:    "ALTER on a table, which the server splits",
			roles:   []schemamodel.Role{clickHouseRole("writer")},
			grants:  []schemamodel.Grant{{Role: "writer", Privileges: []string{"ALTER"}, OnTable: "shop.orders"}},
			wantErr: `(?s).*records it as ALTER TABLE and ALTER VIEW.*`,
		},
		{
			name:    "SHOW on a table, which the server splits",
			roles:   []schemamodel.Role{clickHouseRole("reader")},
			grants:  []schemamodel.Grant{{Role: "reader", Privileges: []string{"SHOW"}, OnTable: "shop.orders"}},
			wantErr: `(?s).*records it as SHOW TABLES, SHOW COLUMNS and SHOW DICTIONARIES.*`,
		},
		{
			name:    "SHOW ACCESS, which the server renames at every scope",
			roles:   []schemamodel.Role{clickHouseRole("reader")},
			grants:  []schemamodel.Grant{{Role: "reader", Privileges: []string{"show access"}, OnSchema: "shop"}},
			wantErr: `(?s).*records it as SHOW ROW POLICIES.*`,
		},
		{
			// Refused at both scopes even though 24.10 stores it under its own
			// name, because a declaration that stops converging on an upgrade
			// is not one Ptah accepts.
			name:    "SYSTEM FLUSH, which only the older line round-trips",
			roles:   []schemamodel.Role{clickHouseRole("ops")},
			grants:  []schemamodel.Grant{{Role: "ops", Privileges: []string{"SYSTEM FLUSH"}, OnSchema: "shop"}},
			wantErr: `(?s).*records it as the individual SYSTEM FLUSH privileges.*`,
		},
		{
			name:    "a column-scoped privilege",
			roles:   []schemamodel.Role{clickHouseRole("reader")},
			grants:  []schemamodel.Grant{{Role: "reader", Privileges: []string{"SELECT(id)"}, OnTable: "shop.orders"}},
			wantErr: `(?s).*column-scoped privilege "SELECT\(id\)".*`,
		},
		{
			name:    "no privilege at all",
			roles:   []schemamodel.Role{clickHouseRole("reader")},
			grants:  []schemamodel.Grant{{Role: "reader", OnSchema: "shop"}},
			wantErr: `(?s).*grant to role "reader" names no privilege.*`,
		},
		{
			// Measured on 26.7.3.19: with no principal of that name the GRANT
			// fails at Code 511 partway through a migration, and with a USER of
			// that name it SUCCEEDS and lands on the user, where the reader
			// never sees it again.
			name:    "a grant to a role the schema does not declare",
			roles:   []schemamodel.Role{clickHouseRole("reader")},
			grants:  []schemamodel.Grant{{Role: "analyst", Privileges: []string{"SELECT"}, OnSchema: "shop"}},
			wantErr: `(?s).*grant names role "analyst", which this schema does not declare.*`,
		},
		{
			// Role names are compared exactly. ClickHouse identifiers are
			// case-sensitive, so `Reader` and `reader` are two principals and
			// declaring one does not declare the other.
			name:    "a grant whose grantee differs from the declared role only in case",
			roles:   []schemamodel.Role{clickHouseRole("reader")},
			grants:  []schemamodel.Grant{{Role: "Reader", Privileges: []string{"SELECT"}, OnSchema: "shop"}},
			wantErr: `(?s).*grant names role "Reader", which this schema does not declare.*`,
		},
		{
			name:  "the absorption pair the server would collapse",
			roles: []schemamodel.Role{clickHouseRole("reader")},
			grants: []schemamodel.Grant{
				{Role: "reader", Privileges: []string{"SELECT"}, OnSchema: "shop"},
				{Role: "reader", Privileges: []string{"SELECT"}, OnTable: "shop.orders"},
			},
			wantErr: `(?s).*declares SELECT on both shop\.\* and shop\.orders.*can never converge.*`,
		},
		{
			name:  "an exact duplicate is the same collapse",
			roles: []schemamodel.Role{clickHouseRole("reader")},
			grants: []schemamodel.Grant{
				{Role: "reader", Privileges: []string{"SELECT"}, OnTable: "shop.orders"},
				{Role: "reader", Privileges: []string{"SELECT"}, OnTable: "shop.orders"},
			},
			wantErr: `(?s).*declares SELECT on both shop\.orders and shop\.orders.*`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := clickhouserbac.ValidateDeclared(platform.ClickHouse, test.roles, test.grants, "")
			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

// TestValidateDeclared_LeavesOtherDialectsAlone is the non-interference
// control, and it is the assertion this package most needs.
//
// Every refusal above describes ClickHouse. Applied to PostgreSQL they would
// refuse the role model PostgreSQL is built on — a password, LOGIN, SUPERUSER
// — so a gate that fired on the wrong dialect would not merely be noisy, it
// would break the dialect this repository has always supported. The rows below
// are declarations PostgreSQL accepts and ClickHouse refuses; every one must
// pass here.
func TestValidateDeclared_LeavesOtherDialectsAlone(t *testing.T) {
	roles := []schemamodel.Role{{
		Name: "app_user", Login: true, Password: "hunter2",
		Superuser: true, CreateDB: true, CreateRole: true, Replication: true,
	}}
	grants := []schemamodel.Grant{
		{Role: "app_user", Privileges: []string{"ALL"}, OnSchema: "public"},
		{Role: "app_user", Privileges: []string{"SELECT"}, OnSequence: "orders_id_seq"},
		{Role: "app_user", Privileges: []string{"SELECT"}, OnSchema: "public"},
		{Role: "app_user", Privileges: []string{"SELECT"}, OnTable: "public.orders"},
	}

	dialects := []string{
		platform.Postgres,
		platform.MySQL,
		platform.MariaDB,
		platform.SQLite,
		platform.SQLServer,
		platform.CockroachDB,
		platform.YugabyteDB,
	}

	for _, dialect := range dialects {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(clickhouserbac.ValidateDeclared(dialect, roles, grants, ""), qt.IsNil)
		})
	}
}

// TestValidateDeclared_RefusesTheSameDeclarationOnClickHouse is the other half
// of the control above: the identical input, on the dialect this package owns,
// must be refused. Without it, a ValidateDeclared that returned nil for every
// dialect would satisfy the non-interference test completely.
func TestValidateDeclared_RefusesTheSameDeclarationOnClickHouse(t *testing.T) {
	c := qt.New(t)

	roles := []schemamodel.Role{{
		Name: "app_user", Login: true, Password: "hunter2",
		Superuser: true, CreateDB: true, CreateRole: true, Replication: true,
	}}
	grants := []schemamodel.Grant{
		{Role: "app_user", Privileges: []string{"ALL"}, OnSchema: "public"},
		{Role: "app_user", Privileges: []string{"SELECT"}, OnSequence: "orders_id_seq"},
	}

	err := clickhouserbac.ValidateDeclared(platform.ClickHouse, roles, grants, "")

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, "declares a password")
	c.Assert(err.Error(), qt.Contains, "declares login")
	c.Assert(err.Error(), qt.Contains, "ClickHouse has no sequences")
}

// TestValidateDeclared_NeverEchoesACredential pins the secrets rule at the one
// place a declared credential meets an error string. The refusal names the
// role; the value must not travel with it, because this error reaches stderr, a
// plan document, and whatever collects them.
func TestValidateDeclared_NeverEchoesACredential(t *testing.T) {
	c := qt.New(t)

	const secret = "s3cr3t-value-that-must-not-appear"
	roles := []schemamodel.Role{{Name: "reader", Inherit: true, Password: secret}}

	err := clickhouserbac.ValidateDeclared(platform.ClickHouse, roles, nil, "")

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, `role "reader"`)
	c.Assert(err.Error(), qt.Not(qt.Contains), secret)
}

// TestValidateDeclared_IsDeterministic guards the diagnostic against map
// iteration order. The absorption check keys its work by role and privilege in
// a map, and a message that names a different offender on each run is one no
// test can pin and no reader can trust.
func TestValidateDeclared_IsDeterministic(t *testing.T) {
	c := qt.New(t)

	roles := []schemamodel.Role{clickHouseRole("a"), clickHouseRole("b"), clickHouseRole("c")}
	grants := []schemamodel.Grant{
		{Role: "c", Privileges: []string{"SELECT"}, OnSchema: "shop"},
		{Role: "c", Privileges: []string{"SELECT"}, OnTable: "shop.orders"},
		{Role: "a", Privileges: []string{"INSERT"}, OnSchema: "warehouse"},
		{Role: "a", Privileges: []string{"INSERT"}, OnTable: "warehouse.items"},
	}

	first := clickhouserbac.ValidateDeclared(platform.ClickHouse, roles, grants, "")
	c.Assert(first, qt.IsNotNil)

	for range 20 {
		again := clickhouserbac.ValidateDeclared(platform.ClickHouse, roles, grants, "")
		c.Assert(again, qt.IsNotNil)
		c.Assert(again.Error(), qt.Equals, first.Error())
	}
}

func TestGrantGroupAbsorption(t *testing.T) {
	for _, test := range []struct{ group, member, schema, table string }{
		{"ALTER TABLE", "ALTER COLUMN", "", "shop.events"},
		{"ALTER TABLE", "UPDATE", "", "shop.events"},
		{"INDEX", "ALTER ORDER BY", "", "shop.events"},
		{"ALTER TABLE", "UNFREEZE", "", "shop.events"},
		{"ALTER TABLE", "STATISTIC", "", "shop.events"},
		{"ALTER TABLE", "CONSTRAINT", "", "shop.events"},
		{"ALTER TABLE", "PROJECTION", "", "shop.events"},
		{"ACCESS MANAGEMENT", "SHOW ACCESS", "shop", ""},
		{"ALTER", "ALTER DELETE", "shop", ""},
		{"ALTER", "ALTER TABLE", "shop", ""},
	} {
		t.Run(test.group+"/"+test.member, func(t *testing.T) {
			c := qt.New(t)
			grants := []schemamodel.Grant{
				{Role: "app", Privileges: []string{test.group}, OnSchema: test.schema, OnTable: test.table},
				{Role: "app", Privileges: []string{test.member}, OnTable: "shop.events"},
			}
			c.Assert(clickhouserbac.ValidateDeclared(platform.ClickHouse, []schemamodel.Role{clickHouseRole("app")}, grants, ""), qt.ErrorMatches, "(?s).*absorbs.*")
		})
	}
}

// ClickHouse 26.12.6.9 accepts USAGE but records no row in system.grants.
func TestUsageNamesNoPrivilege(t *testing.T) {
	c := qt.New(t)
	grants := []schemamodel.Grant{{Role: "app", Privileges: []string{"USAGE"}, OnTable: "shop.events"}}
	c.Assert(clickhouserbac.ValidateDeclared(platform.ClickHouse, []schemamodel.Role{clickHouseRole("app")}, grants, ""), qt.ErrorMatches, "(?s).*names no privilege.*")
}
