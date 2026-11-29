package oracle_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/engine/builtin"
)

// TestOracleRoleStatements pins every role and grant shape against what a live
// server accepts.
//
// Each rendered row below was executed on 23.26.2.0.0 and answered ok; each
// refusal carries the server's own error number for the statement it declines
// to write. Emitting a comment for all of them is the answer this replaces
// (stokaro/ptah#1920).
func TestOracleRoleStatements(t *testing.T) {
	tests := []struct {
		name string
		node ast.Node
		// want is the rendered statement, empty where the renderer refuses.
		want string
		// wantErr is the substring the refusal carries.
		wantErr string
	}{
		{
			name: "a plain role renders unguarded",
			node: &ast.CreateRoleNode{Name: "app_reader"},
			// No IF NOT EXISTS: a second CREATE ROLE answers ORA-01921 and the
			// clause is not accepted.
			want: "CREATE ROLE app_reader;",
		},
		{
			// In Oracle the thing that logs in is a USER. Rendering CREATE ROLE
			// here would be accepted by the server and would not create what
			// was declared.
			name:    "a login role is refused rather than turned into a role",
			node:    &ast.CreateRoleNode{Name: "app_reader", Login: true},
			wantErr: "declares LOGIN, which in Oracle describes a USER",
		},
		{
			name:    "a password is the same refusal",
			node:    &ast.CreateRoleNode{Name: "app_reader", Password: "secret"},
			wantErr: "declares a password",
		},
		{
			name:    "and so is a capability flag a role cannot carry",
			node:    &ast.CreateRoleNode{Name: "app_reader", Superuser: true},
			wantErr: "declares SUPERUSER",
		},
		{
			// Dropping an absent role answers ORA-01919, and Oracle has no
			// IF EXISTS here.
			name: "the drop is unguarded too",
			node: &ast.DropRoleNode{Name: "app_reader"},
			want: "DROP ROLE app_reader;",
		},
		{
			name: "an object privilege carries its ON clause",
			node: &ast.GrantPrivilegeNode{
				Role: "app_reader", Privileges: []string{"SELECT", "INSERT"}, ObjectName: "users",
			},
			want: "GRANT SELECT, INSERT ON users TO app_reader;",
		},
		{
			// A system privilege names no object, and an empty ON clause is a
			// syntax error rather than a harmless extra space.
			name: "a system privilege carries none",
			node: &ast.GrantPrivilegeNode{Role: "app_reader", Privileges: []string{"CREATE SESSION"}},
			want: "GRANT CREATE SESSION TO app_reader;",
		},
		{
			// The engine's own refusal for a role: ORA-01926, measured.
			// Emitting it would render a statement the server rejects, so the
			// plan would fail halfway through instead of before it started.
			// The grantee may be a user, so the refusal calls it neither.
			name: "WITH GRANT OPTION is refused",
			node: &ast.GrantPrivilegeNode{
				Role: "u48", Privileges: []string{"SELECT"}, ObjectName: "users", WithOption: true,
			},
			wantErr: `grant to "u48" carries WITH GRANT OPTION, which a declaration cannot ask for on Oracle: ` +
				`the server refuses the option for a role (ORA-01926), and the grant does not say whether "u48" ` +
				`is a role or a user; declare the grant without WITH GRANT OPTION`,
		},
		{
			name: "the revoke mirrors the grant",
			node: &ast.RevokePrivilegeNode{
				Role: "app_reader", Privileges: []string{"SELECT"}, ObjectName: "users",
			},
			want: "REVOKE SELECT ON users FROM app_reader;",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			rendered, err := builtin.RenderSQL(platform.Oracle, test.node)

			c.Assert(renderErrorText(err), qt.Contains, test.wantErr)
			c.Assert(err != nil, qt.Equals, test.wantErr != "")
			c.Assert(renderedStatement(rendered, err), qt.Equals, test.want)
		})
	}
}

// A revoke of the grant option alone is refused: Oracle has no statement for
// it, ORA-00990 answers `REVOKE GRANT OPTION FOR`, and the plain REVOKE would
// take the privilege the revoke keeps, from the grantee and from everyone it
// granted the privilege to.
func TestOracleRevokesNoGrantOptionAlone(t *testing.T) {
	c := qt.New(t)
	node := ast.NewRevokePrivilege("U48", "TABLE", "app.t48", []string{"SELECT"}).SetGrantOptionFor(true)

	rendered, err := builtin.RenderSQL(platform.Oracle, node)

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `(?s).*oracle: cannot take the grant option on SELECT ON app.t48 from "U48" and leave the `+
		`privilege: Oracle has no statement for it, and a REVOKE also takes the privilege from everyone "U48" granted it `+
		`to; revoke the privilege and grant it again by hand`)
	c.Assert(rendered, qt.Equals, "")
}

func renderErrorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// renderedStatement trims the renderer's trailing newlines so a row states the
// statement rather than its whitespace, and reports nothing for a refusal.
func renderedStatement(rendered string, err error) string {
	if err != nil {
		return ""
	}
	return trimTrailingNewlines(rendered)
}

func trimTrailingNewlines(text string) string {
	for len(text) > 0 && (text[len(text)-1] == '\n' || text[len(text)-1] == '\r') {
		text = text[:len(text)-1]
	}
	return text
}
