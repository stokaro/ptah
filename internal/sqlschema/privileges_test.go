package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/sqlschema"
)

// privilege is one grant or revoked grant as these rows compare it: who, what,
// and on which object, with the target spelled by [schemamodel.Grant.TargetKey]
// so a routine's argument types are part of it.
type privilege struct {
	Role          string
	Target        string
	Privileges    []string
	WithOption    bool
	OptionRevoked bool
}

func privileges(grants []schemamodel.Grant) []privilege {
	if len(grants) == 0 {
		return nil
	}
	out := make([]privilege, 0, len(grants))
	for _, grant := range grants {
		out = append(out, privilege{
			Role: grant.Role, Target: grant.TargetKey(), Privileges: grant.Privileges, WithOption: grant.WithOption,
			OptionRevoked: grant.GrantOptionRevoked,
		})
	}
	return out
}

// TestRead_GrantAndRevoke_HappyPath pins how a schema file's GRANT and REVOKE
// statements compose. A schema file is a script: the later statement about one
// privilege of one grantee on one object wins, and a REVOKE that follows no
// GRANT still says the privilege is absent, because PostgreSQL hands out
// privileges nobody granted -- EXECUTE to PUBLIC on a new function, and what
// ALTER DEFAULT PRIVILEGES gives a role on a new table.
func TestRead_GrantAndRevoke_HappyPath(t *testing.T) {
	tests := []struct {
		name        string
		sql         string
		wantGrants  []privilege
		wantRevoked []privilege
	}{
		{
			name: "the SECURITY DEFINER pair wpmgr writes",
			sql: "REVOKE ALL ON FUNCTION purge_workspace(uuid) FROM PUBLIC;\n" +
				"GRANT EXECUTE ON FUNCTION purge_workspace(uuid) TO wpmgr_app;",
			wantGrants:  []privilege{{Role: "wpmgr_app", Target: "FUNCTION purge_workspace(uuid)", Privileges: []string{"EXECUTE"}}},
			wantRevoked: []privilege{{Role: "PUBLIC", Target: "FUNCTION purge_workspace(uuid)", Privileges: []string{"ALL"}}},
		},
		{
			name: "a table revoke with no grant before it is kept, one privilege each",
			sql:  "REVOKE INSERT, UPDATE, DELETE ON plugin_signatures FROM wpmgr_app;",
			wantRevoked: []privilege{
				{Role: "wpmgr_app", Target: "TABLE plugin_signatures", Privileges: []string{"INSERT"}},
				{Role: "wpmgr_app", Target: "TABLE plugin_signatures", Privileges: []string{"UPDATE"}},
				{Role: "wpmgr_app", Target: "TABLE plugin_signatures", Privileges: []string{"DELETE"}},
			},
		},
		{
			name:        "a revoke after a grant takes the privilege out of it",
			sql:         "GRANT SELECT, INSERT ON t TO r;\nREVOKE INSERT ON t FROM r;",
			wantGrants:  []privilege{{Role: "r", Target: "TABLE t", Privileges: []string{"SELECT"}}},
			wantRevoked: []privilege{{Role: "r", Target: "TABLE t", Privileges: []string{"INSERT"}}},
		},
		{
			name:       "a grant after a revoke leaves the privilege held",
			sql:        "REVOKE SELECT ON t FROM r;\nGRANT SELECT ON t TO r;",
			wantGrants: []privilege{{Role: "r", Target: "TABLE t", Privileges: []string{"SELECT"}}},
		},
		{
			name:        "REVOKE ALL on a table is the absence of every privilege on it",
			sql:         "REVOKE ALL PRIVILEGES ON TABLE t FROM r;",
			wantRevoked: []privilege{{Role: "r", Target: "TABLE t", Privileges: []string{"ALL"}}},
		},
		{
			name:        "REVOKE ALL takes every earlier grant on the table and its columns",
			sql:         "GRANT SELECT, INSERT ON t TO r;\nGRANT UPDATE (a) ON t TO r;\nGRANT SELECT ON u TO r;\nREVOKE ALL ON t FROM r;",
			wantGrants:  []privilege{{Role: "r", Target: "TABLE u", Privileges: []string{"SELECT"}}},
			wantRevoked: []privilege{{Role: "r", Target: "TABLE t", Privileges: []string{"ALL"}}},
		},
		{
			name:        "a grant after REVOKE ALL is the one privilege held",
			sql:         "REVOKE ALL ON t FROM r;\nGRANT SELECT ON t TO r;",
			wantGrants:  []privilege{{Role: "r", Target: "TABLE t", Privileges: []string{"SELECT"}}},
			wantRevoked: []privilege{{Role: "r", Target: "TABLE t", Privileges: []string{"ALL"}}},
		},
		{
			name:        "REVOKE ALL after GRANT ALL",
			sql:         "GRANT ALL ON t TO r;\nREVOKE ALL ON t FROM r;",
			wantRevoked: []privilege{{Role: "r", Target: "TABLE t", Privileges: []string{"ALL"}}},
		},
		{
			name: "GRANT OPTION FOR ALL clears the option on what the file granted",
			sql:  "GRANT SELECT, INSERT ON t TO r WITH GRANT OPTION;\nREVOKE GRANT OPTION FOR ALL ON t FROM r;",
			wantGrants: []privilege{
				{Role: "r", Target: "TABLE t", Privileges: []string{"SELECT"}, OptionRevoked: true},
				{Role: "r", Target: "TABLE t", Privileges: []string{"INSERT"}, OptionRevoked: true},
			},
		},
		{
			name:       "GRANT OPTION FOR clears the option and keeps the privilege",
			sql:        "GRANT SELECT ON t TO r WITH GRANT OPTION;\nREVOKE GRANT OPTION FOR SELECT ON t FROM r;",
			wantGrants: []privilege{{Role: "r", Target: "TABLE t", Privileges: []string{"SELECT"}, OptionRevoked: true}},
		},
		{
			name:       "GRANT OPTION FOR a privilege granted without it",
			sql:        "GRANT SELECT ON t TO r;\nREVOKE GRANT OPTION FOR SELECT ON t FROM r;",
			wantGrants: []privilege{{Role: "r", Target: "TABLE t", Privileges: []string{"SELECT"}, OptionRevoked: true}},
		},
		{
			name: "a GRANT WITH GRANT OPTION after GRANT OPTION FOR",
			sql: "GRANT SELECT ON t TO r WITH GRANT OPTION;\nREVOKE GRANT OPTION FOR SELECT ON t FROM r;\n" +
				"GRANT SELECT ON t TO r WITH GRANT OPTION;",
			wantGrants: []privilege{{Role: "r", Target: "TABLE t", Privileges: []string{"SELECT"}, WithOption: true}},
		},
		{
			name: "a GRANT WITH GRANT OPTION after GRANT OPTION FOR of two privileges",
			sql: "GRANT SELECT, INSERT ON t TO r WITH GRANT OPTION;\nREVOKE GRANT OPTION FOR SELECT, INSERT ON t FROM r;\n" +
				"GRANT SELECT ON t TO r WITH GRANT OPTION;",
			wantGrants: []privilege{
				{Role: "r", Target: "TABLE t", Privileges: []string{"INSERT"}, OptionRevoked: true},
				{Role: "r", Target: "TABLE t", Privileges: []string{"SELECT"}, WithOption: true},
			},
		},
		{
			name: "GRANT OPTION FOR ALL beside a column grant without the option",
			sql:  "GRANT SELECT ON t TO r WITH GRANT OPTION;\nGRANT UPDATE (name) ON t TO r;\nREVOKE GRANT OPTION FOR ALL ON t FROM r;",
			wantGrants: []privilege{
				{Role: "r", Target: "TABLE t (name)", Privileges: []string{"UPDATE"}},
				{Role: "r", Target: "TABLE t", Privileges: []string{"SELECT"}, OptionRevoked: true},
			},
		},
		{
			name: "GRANT OPTION FOR a privilege the column grant does not carry",
			sql: "GRANT SELECT ON t TO r WITH GRANT OPTION;\nGRANT UPDATE (name) ON t TO r WITH GRANT OPTION;\n" +
				"REVOKE GRANT OPTION FOR SELECT ON t FROM r;",
			wantGrants: []privilege{
				{Role: "r", Target: "TABLE t (name)", Privileges: []string{"UPDATE"}, WithOption: true},
				{Role: "r", Target: "TABLE t", Privileges: []string{"SELECT"}, OptionRevoked: true},
			},
		},
		{
			name:       "GRANT OPTION FOR on the columns that carry it",
			sql:        "GRANT UPDATE (name) ON t TO r WITH GRANT OPTION;\nREVOKE GRANT OPTION FOR UPDATE (name) ON t FROM r;",
			wantGrants: []privilege{{Role: "r", Target: "TABLE t (name)", Privileges: []string{"UPDATE"}, OptionRevoked: true}},
		},
		{
			name: "GRANT OPTION FOR ALL after the option is revoked on the columns",
			sql: "GRANT SELECT ON t TO r WITH GRANT OPTION;\nGRANT UPDATE (name) ON t TO r WITH GRANT OPTION;\n" +
				"REVOKE GRANT OPTION FOR UPDATE (name) ON t FROM r;\nREVOKE GRANT OPTION FOR ALL ON t FROM r;",
			wantGrants: []privilege{
				{Role: "r", Target: "TABLE t (name)", Privileges: []string{"UPDATE"}, OptionRevoked: true},
				{Role: "r", Target: "TABLE t", Privileges: []string{"SELECT"}, OptionRevoked: true},
			},
		},
		{
			name: "GRANT OPTION FOR ALL beside a column grant on a table in another schema",
			sql: "GRANT SELECT ON a.t TO r WITH GRANT OPTION;\nGRANT UPDATE (name) ON b.t TO r WITH GRANT OPTION;\n" +
				"REVOKE GRANT OPTION FOR ALL ON a.t FROM r;",
			wantGrants: []privilege{
				{Role: "r", Target: "TABLE b.t (name)", Privileges: []string{"UPDATE"}, WithOption: true},
				{Role: "r", Target: "TABLE a.t", Privileges: []string{"SELECT"}, OptionRevoked: true},
			},
		},
		{
			name: "GRANT OPTION FOR ALL beside a column grant on a quoted table of another case",
			sql: "GRANT SELECT ON t TO r WITH GRANT OPTION;\nGRANT UPDATE (name) ON \"T\" TO r WITH GRANT OPTION;\n" +
				"REVOKE GRANT OPTION FOR ALL ON t FROM r;",
			wantGrants: []privilege{
				{Role: "r", Target: "TABLE T (name)", Privileges: []string{"UPDATE"}, WithOption: true},
				{Role: "r", Target: "TABLE t", Privileges: []string{"SELECT"}, OptionRevoked: true},
			},
		},
		{
			name: "GRANT OPTION FOR ALL beside another role's column grant",
			sql: "GRANT SELECT ON t TO r WITH GRANT OPTION;\nGRANT UPDATE (name) ON t TO other WITH GRANT OPTION;\n" +
				"REVOKE GRANT OPTION FOR ALL ON t FROM r;",
			wantGrants: []privilege{
				{Role: "other", Target: "TABLE t (name)", Privileges: []string{"UPDATE"}, WithOption: true},
				{Role: "r", Target: "TABLE t", Privileges: []string{"SELECT"}, OptionRevoked: true},
			},
		},
		{
			name:       "GRANT ALL on a routine is EXECUTE",
			sql:        "GRANT ALL ON PROCEDURE archive(integer) TO r;",
			wantGrants: []privilege{{Role: "r", Target: "PROCEDURE archive(integer)", Privileges: []string{"EXECUTE"}}},
		},
		{
			name:        "PUBLIC in lower case and quoted lower case is the keyword",
			sql:         "revoke execute on function f() from public;\nGRANT EXECUTE ON FUNCTION g() TO \"public\";",
			wantGrants:  []privilege{{Role: "PUBLIC", Target: "FUNCTION g()", Privileges: []string{"EXECUTE"}}},
			wantRevoked: []privilege{{Role: "PUBLIC", Target: "FUNCTION f()", Privileges: []string{"EXECUTE"}}},
		},
		{
			name:       "FUNCTION and ROUTINE name the same routine",
			sql:        "REVOKE EXECUTE ON FUNCTION f(uuid) FROM PUBLIC;\nGRANT EXECUTE ON ROUTINE f(UUID) TO PUBLIC;",
			wantGrants: []privilege{{Role: "PUBLIC", Target: "ROUTINE f(uuid)", Privileges: []string{"EXECUTE"}}},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(test.sql), platform.Postgres)

			c.Assert(err, qt.IsNil)
			c.Assert(privileges(database.Grants), qt.DeepEquals, test.wantGrants)
			c.Assert(privileges(database.RevokedGrants), qt.DeepEquals, test.wantRevoked)
		})
	}
}

// TestRead_GrantAndRevoke_FailurePath pins the compositions refused rather than
// approximated. Each has a reading the model cannot state: a privilege held
// without its grant option when the file never granted it, and one privilege
// taken out of an ALL whose members depend on the server version.
func TestRead_GrantAndRevoke_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		sql     string
		wantErr string
	}{
		{
			name: "GRANT OPTION FOR with no grant in the file",
			sql:  "REVOKE GRANT OPTION FOR SELECT ON t FROM r;",
			wantErr: "REVOKE GRANT OPTION FOR SELECT ON TABLE t FROM r names a grant this schema does not make: " +
				"declare `GRANT SELECT ON TABLE t TO r;` before this REVOKE",
		},
		{
			name: "GRANT OPTION FOR ALL with no grant in the file",
			sql:  "REVOKE GRANT OPTION FOR ALL ON t FROM r;",
			wantErr: "REVOKE GRANT OPTION FOR ALL ON TABLE t FROM r names a grant this schema does not make: " +
				"declare `GRANT ALL ON TABLE t TO r;` before this REVOKE",
		},
		{
			name:    "REVOKE ALL on a column after a grant on the whole table",
			sql:     "GRANT SELECT ON t TO r;\nREVOKE ALL (a) ON t FROM r;",
			wantErr: `REVOKE ALL \(a\) ON t FROM r follows a GRANT on the whole table, which covers every column, .*`,
		},
		{
			name:    "a column revoke after GRANT ALL on the whole table",
			sql:     "GRANT ALL ON t TO r;\nREVOKE SELECT (a) ON t FROM r;",
			wantErr: `REVOKE SELECT \(a\) ON t FROM r follows a GRANT of SELECT on the whole table, which covers every column, .*`,
		},
		{
			name:    "a revoke of one privilege after GRANT ALL on a table",
			sql:     "GRANT ALL ON t TO r;\nREVOKE TRUNCATE ON t FROM r;",
			wantErr: `REVOKE ON TABLE t FROM r follows a GRANT ALL on it, .*name the privileges in the GRANT`,
		},
		{
			name: "GRANT OPTION FOR ALL on a table whose columns carry the option",
			sql: "GRANT SELECT ON t TO r WITH GRANT OPTION;\nGRANT UPDATE (name) ON t TO r WITH GRANT OPTION;\n" +
				"REVOKE GRANT OPTION FOR ALL ON t FROM r;",
			wantErr: `REVOKE GRANT OPTION FOR ALL ON TABLE t FROM r takes the option from grants on the whole table, and an ` +
				`earlier GRANT UPDATE \(name\) ON t gives it on columns, which keep it; declare that GRANT without ` +
				`WITH GRANT OPTION, or revoke the option on those columns before this REVOKE`,
		},
		{
			name: "GRANT OPTION FOR a privilege a column grant also carries",
			sql: "GRANT UPDATE ON t TO r WITH GRANT OPTION;\nGRANT UPDATE (name) ON t TO r WITH GRANT OPTION;\n" +
				"REVOKE GRANT OPTION FOR UPDATE ON t FROM r;",
			wantErr: `REVOKE GRANT OPTION FOR UPDATE ON TABLE t FROM r takes the option from grants on the whole table, and an ` +
				`earlier GRANT UPDATE \(name\) ON t gives it on columns, which keep it; declare that GRANT without ` +
				`WITH GRANT OPTION`,
		},
		{
			name: "GRANT OPTION FOR ALL on a qualified table whose bare name carries the option on columns",
			sql: "GRANT SELECT ON public.t6 TO r WITH GRANT OPTION;\nGRANT UPDATE (name) ON t6 TO r WITH GRANT OPTION;\n" +
				"REVOKE GRANT OPTION FOR ALL ON public.t6 FROM r;",
			wantErr: `REVOKE GRANT OPTION FOR ALL ON TABLE public.t6 FROM r takes the option from grants on the whole table, ` +
				`and an earlier GRANT UPDATE \(name\) ON t6 gives it on columns, which keep it; .*`,
		},
		{
			name: "GRANT OPTION FOR ALL on a bare table whose qualified name carries the option on columns",
			sql: "GRANT SELECT ON t6 TO r WITH GRANT OPTION;\nGRANT UPDATE (name) ON public.t6 TO r WITH GRANT OPTION;\n" +
				"REVOKE GRANT OPTION FOR ALL ON t6 FROM r;",
			wantErr: `REVOKE GRANT OPTION FOR ALL ON TABLE t6 FROM r takes the option from grants on the whole table, ` +
				`and an earlier GRANT UPDATE \(name\) ON public.t6 gives it on columns, which keep it; .*`,
		},
		{
			name: "GRANT OPTION FOR ALL on a table whose columns carry the option under a quoted name",
			sql: "GRANT SELECT ON t6 TO r WITH GRANT OPTION;\nGRANT UPDATE (name) ON \"t6\" TO r WITH GRANT OPTION;\n" +
				"REVOKE GRANT OPTION FOR ALL ON t6 FROM r;",
			wantErr: `REVOKE GRANT OPTION FOR ALL ON TABLE t6 FROM r takes the option from grants on the whole table, .*`,
		},
		{
			name: "GRANT OPTION FOR ALL on a table whose columns carry the option under another case",
			sql: "GRANT SELECT ON t6 TO r WITH GRANT OPTION;\nGRANT UPDATE (name) ON T6 TO r WITH GRANT OPTION;\n" +
				"REVOKE GRANT OPTION FOR ALL ON t6 FROM r;",
			wantErr: `REVOKE GRANT OPTION FOR ALL ON TABLE t6 FROM r takes the option from grants on the whole table, .*`,
		},
		{
			name: "GRANT OPTION FOR a privilege a column grant of ALL carries",
			sql: "GRANT UPDATE ON t3 TO r WITH GRANT OPTION;\nGRANT ALL (name) ON t3 TO r WITH GRANT OPTION;\n" +
				"REVOKE GRANT OPTION FOR UPDATE ON t3 FROM r;",
			wantErr: `REVOKE GRANT OPTION FOR UPDATE ON TABLE t3 FROM r takes the option from grants on the whole table, ` +
				`and an earlier GRANT ALL \(name\) ON t3 gives it on columns, which keep it; declare that GRANT without ` +
				`WITH GRANT OPTION`,
		},
		{
			name: "a column revoke on a bare table after a grant on its qualified name",
			sql:  "GRANT UPDATE ON public.t TO r;\nREVOKE UPDATE (name) ON t FROM r;",
			wantErr: `REVOKE UPDATE \(name\) ON t FROM r follows a GRANT of UPDATE on the whole table, which covers every column, ` +
				`so revoking it on columns takes nothing away; grant it on the columns that keep it instead; ` +
				`if t and public.t are different tables, qualify both`,
		},
		{
			name: "GRANT OPTION FOR on a bare table whose qualified name holds the privilege on the whole table",
			sql: "GRANT UPDATE ON t TO r WITH GRANT OPTION;\nGRANT UPDATE (name) ON public.t TO r WITH GRANT OPTION;\n" +
				"REVOKE GRANT OPTION FOR UPDATE ON t FROM r;",
			wantErr: `REVOKE GRANT OPTION FOR UPDATE ON TABLE t FROM r takes the option from grants on the whole table, and an ` +
				`earlier GRANT UPDATE \(name\) ON public.t gives it on columns, which keep it; declare that GRANT without ` +
				`WITH GRANT OPTION; if t and public.t are different tables, qualify both`,
		},
		{
			name:    "GRANT OPTION FOR on columns after a grant on the whole table",
			sql:     "GRANT UPDATE ON t TO r WITH GRANT OPTION;\nREVOKE GRANT OPTION FOR UPDATE (name) ON t FROM r;",
			wantErr: `REVOKE GRANT OPTION FOR UPDATE \(name\) ON t FROM r follows a GRANT of UPDATE on the whole table, .*`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(test.sql), platform.Postgres)

			c.Assert(err, qt.ErrorMatches, `(?s).*`+test.wantErr)
			c.Assert(database.Grants, qt.IsNil)
		})
	}
}

// Oracle has no statement that takes the grant option and leaves the
// privilege, so a REVOKE GRANT OPTION FOR read for it is refused by name, after
// a GRANT of the privilege WITH GRANT OPTION as well as without one, and nothing
// is read. The same statements read for PostgreSQL are kept; see
// TestRead_GrantAndRevoke_HappyPath.
func TestRead_GrantOptionRevokeForOracle_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		sql     string
		wantErr string
	}{
		{
			name:    "after the GRANT it takes the option from",
			sql:     "GRANT SELECT ON t TO r WITH GRANT OPTION;\nREVOKE GRANT OPTION FOR SELECT ON t FROM r;",
			wantErr: `REVOKE GRANT OPTION FOR SELECT ON TABLE t FROM r: oracle has no statement`,
		},
		{
			name:    "of ALL",
			sql:     "GRANT SELECT, INSERT ON t TO r WITH GRANT OPTION;\nREVOKE GRANT OPTION FOR ALL ON t FROM r;",
			wantErr: `REVOKE GRANT OPTION FOR ALL ON TABLE t FROM r: oracle has no statement`,
		},
		{
			name:    "with no grant in the file",
			sql:     "REVOKE GRANT OPTION FOR SELECT ON t FROM r;",
			wantErr: `REVOKE GRANT OPTION FOR SELECT ON TABLE t FROM r: oracle has no statement`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(test.sql), platform.Oracle)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, `(?s).*`+test.wantErr+` that takes the grant option and leaves the privilege, `+
				`and a REVOKE also takes the privilege from everyone r granted it to; declare the GRANT without WITH GRANT `+
				`OPTION, and take an option the server holds by revoking the privilege and granting it again by hand`)
			c.Assert(database.Grants, qt.IsNil)
		})
	}
}

// TestRead_GrantOptionRevokeOutsideOracle_HappyPath reads a REVOKE GRANT
// OPTION FOR as the GRANT it follows, held without the option, on each server
// that has a statement taking the option alone. Oracle has none and refuses
// it (TestRead_GrantOptionRevokeForOracle_FailurePath); a descriptor that
// claimed the same of one of these would turn the read into that refusal.
func TestRead_GrantOptionRevokeOutsideOracle_HappyPath(t *testing.T) {
	for _, source := range []string{platform.MySQL, platform.MariaDB, platform.SQLServer} {
		t.Run(source, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte("GRANT SELECT ON t TO r WITH GRANT OPTION;\n"+
				"REVOKE GRANT OPTION FOR SELECT ON t FROM r;"), source)

			c.Assert(err, qt.IsNil)
			c.Assert(privileges(database.Grants), qt.DeepEquals, []privilege{
				{Role: "r", Target: "TABLE t", Privileges: []string{"SELECT"}, OptionRevoked: true},
			})
			c.Assert(database.RevokedGrants, qt.HasLen, 0)
		})
	}
}

// TestRead_RevokeAll_HappyPath pins that REVOKE ALL reads as ALL from every
// source platform. What ALL names differs from one server to the next -- on
// MySQL 8.4.13 it covers ALTER, DROP and INDEX, which no PostgreSQL table
// privilege is called -- so a list written here would leave the rest held.
func TestRead_RevokeAll_HappyPath(t *testing.T) {
	tests := []struct {
		platform string
		sql      string
		want     []privilege
	}{
		{platform: platform.Postgres, sql: "REVOKE ALL ON t1 FROM r;", want: []privilege{{Role: "r", Target: "TABLE t1", Privileges: []string{"ALL"}}}},
		{platform: platform.MySQL, sql: "REVOKE ALL ON t1 FROM r;", want: []privilege{{Role: "r", Target: "TABLE t1", Privileges: []string{"ALL"}}}},
		{platform: platform.MariaDB, sql: "REVOKE ALL PRIVILEGES ON t1 FROM r;", want: []privilege{{Role: "r", Target: "TABLE t1", Privileges: []string{"ALL"}}}},
		{platform: platform.SQLServer, sql: "REVOKE ALL ON t1 FROM r;", want: []privilege{{Role: "r", Target: "TABLE t1", Privileges: []string{"ALL"}}}},
	}

	for _, test := range tests {
		t.Run(test.platform, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(test.sql), test.platform)

			c.Assert(err, qt.IsNil)
			c.Assert(database.Grants, qt.HasLen, 0)
			c.Assert(privileges(database.RevokedGrants), qt.DeepEquals, test.want)
		})
	}
}

// TestRead_MySQLGrantTargets_HappyPath pins the targets a MySQL-family grant
// names without a database: `*`, the database the session selects, which
// reads as a grant on the database itself, and a function or a procedure by
// its name alone. ALL on a routine is EXECUTE and ALTER ROUTINE there, as the
// descriptor lists it, on every release of both servers.
func TestRead_MySQLGrantTargets_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		platform string
		sql      string
		want     []privilege
	}{
		{
			name: "the selected database", platform: platform.MySQL, sql: "GRANT INSERT, EXECUTE ON * TO r WITH GRANT OPTION;",
			want: []privilege{{Role: "r", Target: "DATABASE", Privileges: []string{"INSERT", "EXECUTE"}, WithOption: true}},
		},
		{
			name: "a function", platform: platform.MariaDB, sql: "GRANT EXECUTE ON FUNCTION f1 TO r;",
			want: []privilege{{Role: "r", Target: "FUNCTION f1()", Privileges: []string{"EXECUTE"}}},
		},
		{
			name: "ALL on a procedure", platform: platform.MySQL, sql: "GRANT ALL ON PROCEDURE p1 TO r;",
			want: []privilege{{Role: "r", Target: "PROCEDURE p1()", Privileges: []string{"ALTER ROUTINE", "EXECUTE"}}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(test.sql), test.platform)

			c.Assert(err, qt.IsNil)
			c.Assert(privileges(database.Grants), qt.DeepEquals, test.want)
		})
	}
}

// TestRead_RoutineGrantKinds_HappyPath pins that a statement on a function and
// one on a procedure of the same name are about two routines, which MySQL and
// MariaDB keep in two namespaces, so a REVOKE on one leaves a GRANT on the
// other in place. ROUTINE, which PostgreSQL accepts for either kind, still
// takes the grant on the function of its name.
func TestRead_RoutineGrantKinds_HappyPath(t *testing.T) {
	tests := []struct {
		name        string
		platform    string
		sql         string
		wantGrants  []privilege
		wantRevoked []privilege
	}{
		{
			name:     "a function and a procedure of one name are two grants",
			platform: platform.MySQL,
			sql:      "GRANT EXECUTE ON FUNCTION x TO rvk;\nGRANT EXECUTE ON PROCEDURE x TO rvk;",
			wantGrants: []privilege{
				{Role: "rvk", Target: "FUNCTION x()", Privileges: []string{"EXECUTE"}},
				{Role: "rvk", Target: "PROCEDURE x()", Privileges: []string{"EXECUTE"}},
			},
		},
		{
			name:     "a revoke on the procedure leaves the grant on the function",
			platform: platform.MariaDB,
			sql: "GRANT EXECUTE ON FUNCTION x TO rvk;\nGRANT EXECUTE ON PROCEDURE x TO rvk;\n" +
				"REVOKE EXECUTE ON PROCEDURE x FROM rvk;",
			wantGrants:  []privilege{{Role: "rvk", Target: "FUNCTION x()", Privileges: []string{"EXECUTE"}}},
			wantRevoked: []privilege{{Role: "rvk", Target: "PROCEDURE x()", Privileges: []string{"EXECUTE"}}},
		},
		{
			name:        "a revoke on a routine takes the grant on the function of its name",
			platform:    platform.Postgres,
			sql:         "GRANT EXECUTE ON FUNCTION f(uuid) TO r;\nREVOKE EXECUTE ON ROUTINE f(uuid) FROM r;",
			wantRevoked: []privilege{{Role: "r", Target: "ROUTINE f(uuid)", Privileges: []string{"EXECUTE"}}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(test.sql), test.platform)

			c.Assert(err, qt.IsNil)
			c.Assert(privileges(database.Grants), qt.DeepEquals, test.wantGrants)
			c.Assert(privileges(database.RevokedGrants), qt.DeepEquals, test.wantRevoked)
		})
	}
}

// TestRead_GranteePublicMySQLFamily_HappyPath reads a grantee spelled public
// as each engine reads it. MySQL has no PUBLIC keyword and compares role names
// by case, so the grantee keeps the case it was written in, with or without
// backticks (stokaro/ptah#6869). MariaDB 10.11 and later has PUBLIC, and reads
// it unquoted in any case as the keyword.
func TestRead_GranteePublicMySQLFamily_HappyPath(t *testing.T) {
	tests := []struct {
		name, dialect, grantee string
		wantRole               string
	}{
		{name: "mysql, lower case", dialect: platform.MySQL, grantee: "public", wantRole: "public"},
		{name: "mysql, lower case in backticks", dialect: platform.MySQL, grantee: "`public`", wantRole: "public"},
		{name: "mysql, mixed case", dialect: platform.MySQL, grantee: "Public", wantRole: "Public"},
		{name: "mysql, capitals", dialect: platform.MySQL, grantee: "PUBLIC", wantRole: "PUBLIC"},
		{name: "mariadb, lower case", dialect: platform.MariaDB, grantee: "public", wantRole: "PUBLIC"},
		{name: "mariadb, capitals", dialect: platform.MariaDB, grantee: "PUBLIC", wantRole: "PUBLIC"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte("CREATE TABLE t1 (id INT PRIMARY KEY);\n"+
				"GRANT SELECT ON t1 TO "+test.grantee+";"), test.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(privileges(database.Grants), qt.DeepEquals,
				[]privilege{{Role: test.wantRole, Target: "TABLE t1", Privileges: []string{"SELECT"}}})
		})
	}
}
