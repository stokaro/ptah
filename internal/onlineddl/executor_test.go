package onlineddl

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/dataext"
	"ptah.run/internal/execpolicy"
	"ptah.run/internal/testutils"
)

// fakeConn satisfies Conn without a database. QueryRowContext must never be
// reached: tests stub the executor's rowCount seam instead.
type fakeConn struct {
	info catalog.ServerInfo
}

func (f fakeConn) Info() catalog.ServerInfo { return f.info }

func (f fakeConn) QueryRowContext(_ context.Context, _ string, _ ...any) dataext.Row {
	panic("QueryRowContext must not be called in unit tests")
}

func mysqlConn() fakeConn {
	// #nosec G101 -- fixture URL with a made-up password, not a credential
	return fakeConn{info: catalog.ServerInfo{Dialect: "mysql", URL: "mysql://app:secret@db.internal:3307/shop"}}
}

// testExecutor returns an executor with recording seams: *ran captures the
// invocation, lookPathErr simulates a missing binary, rows/rowsErr stub the
// row-count estimate.
type invocation struct {
	binary string
	args   []string
}

func testExecutor(cfg Config, ran *[]invocation, lookPathErr error, rows int64, rowsErr error) *Executor {
	e := New(cfg)
	e.run = func(_ context.Context, binary string, args []string) error {
		*ran = append(*ran, invocation{binary: binary, args: args})
		return nil
	}
	e.lookPath = func(file string) (string, error) {
		if lookPathErr != nil {
			return "", lookPathErr
		}
		return "/usr/local/bin/" + file, nil
	}
	e.rowCount = func(_ context.Context, _ Conn, _, _ string) (int64, error) {
		return rows, rowsErr
	}
	return e
}

func assertNoArgContains(t *testing.T, args []string, needle string) {
	t.Helper()
	for _, arg := range args {
		if strings.Contains(arg, needle) {
			t.Fatalf("argv leaked %q in %#v", needle, args)
		}
	}
}

func requireArgPrefix(t *testing.T, args []string, prefix string) string {
	t.Helper()
	for _, arg := range args {
		if value, ok := strings.CutPrefix(arg, prefix); ok {
			return value
		}
	}
	t.Fatalf("argv missing prefix %q: %#v", prefix, args)
	return ""
}

func requireCredentialFileRemoved(t *testing.T, path string) {
	t.Helper()
	// #nosec G703 -- test helper verifies cleanup of a path created by the code under test
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("credential file %s still exists or stat failed unexpectedly: %v", path, err)
	}
}

func requirePTOSCSpec(t *testing.T, args []string) string {
	t.Helper()
	for _, arg := range args {
		if strings.HasPrefix(arg, "h=") {
			return arg
		}
	}
	t.Fatalf("pt-osc argv missing DSN spec: %#v", args)
	return ""
}

func ptoscDSNValue(spec, key string) (string, bool) {
	for part := range strings.SplitSeq(spec, ",") {
		name, value, ok := strings.Cut(part, "=")
		if ok && name == key {
			return value, true
		}
	}
	return "", false
}

func TestExecuteStatement_DirectiveRoutesThroughGhost(t *testing.T) {
	c := qt.New(t)

	var ran []invocation
	e := testExecutor(Config{}, &ran, nil, 0, nil)

	handled, err := e.executeStatement(context.Background(), mysqlConn(),
		"ALTER TABLE users ADD COLUMN bio TEXT",
		map[string]string{DirectiveTool: ToolGhost})

	c.Assert(err, qt.IsNil)
	c.Assert(handled, qt.IsTrue)
	c.Assert(ran, qt.HasLen, 1)
	c.Assert(ran[0].binary, qt.Equals, "gh-ost")
	c.Assert(ran[0].args[:6], qt.DeepEquals, []string{
		"--host=db.internal",
		"--port=3307",
		"--user=app",
		"--database=shop",
		"--table=users",
		"--alter=ADD COLUMN bio TEXT",
	})
	confPath := requireArgPrefix(t, ran[0].args, "--conf=")
	assertNoArgContains(t, ran[0].args, "secret")
	requireCredentialFileRemoved(t, confPath)
	c.Assert(ran[0].args[len(ran[0].args)-1], qt.Equals, "--execute")
}

func TestExecuteStatement_GhostRefusesNewUniqueKeys(t *testing.T) {
	tests := []struct {
		name       string
		clause     string
		config     Config
		directives map[string]string
	}{
		{
			name:   "threshold and unique constraint",
			clause: "ADD CONSTRAINT email_unique UNIQUE (email)",
			config: Config{Tool: ToolGhost, ThresholdRows: 100, Fallback: FallbackError},
		},
		{
			name:       "explicit tool and primary key",
			clause:     "ADD PRIMARY KEY (id)",
			directives: map[string]string{DirectiveTool: ToolGhost},
		},
		{
			name:       "explicit tool and modified column",
			clause:     "MODIFY COLUMN `email` VARCHAR(50) UNIQUE",
			directives: map[string]string{DirectiveTool: ToolGhost},
		},
		{
			name:       "explicit tool and changed column in a compound alter",
			clause:     "ADD note VARCHAR(25) DEFAULT 'comma, inside', CHANGE email address VARCHAR(255) UNIQUE KEY",
			directives: map[string]string{DirectiveTool: ToolGhost},
		},
		{
			name:       "explicit tool and a parenthesized column list",
			clause:     "ADD COLUMN (x INT, token VARCHAR(6) UNIQUE)",
			directives: map[string]string{DirectiveTool: ToolGhost},
		},
		{
			name:       "bare inline primary key",
			clause:     "ADD COLUMN token INT KEY",
			directives: map[string]string{DirectiveTool: ToolGhost},
		},
		{
			name:       "identifier distinct from an ASCII keyword",
			clause:     "ADD ſpatial INT KEY",
			directives: map[string]string{DirectiveTool: ToolGhost},
		},
		{
			name:       "executable comment",
			clause:     "ADD /*!50000 UNIQUE */ KEY email_idx (email)",
			directives: map[string]string{DirectiveTool: ToolGhost},
		},
		{
			name:       "serial type in an added column",
			clause:     "ADD COLUMN id SERIAL",
			directives: map[string]string{DirectiveTool: ToolGhost},
		},
		{
			name:       "serial type in an added column group",
			clause:     "ADD (category INT, id SERIAL)",
			directives: map[string]string{DirectiveTool: ToolGhost},
		},
		{
			name:       "serial type in a changed column",
			clause:     "CHANGE old_id id SERIAL",
			directives: map[string]string{DirectiveTool: ToolGhost},
		},
		{
			name:       "serial attribute in a modified column",
			clause:     "MODIFY id BIGINT UNSIGNED SERIAL DEFAULT VALUE",
			directives: map[string]string{DirectiveTool: ToolGhost},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var ran []invocation
			e := testExecutor(test.config, &ran, nil, 100, nil)

			handled, err := e.executeStatement(t.Context(), mysqlConn(), "ALTER TABLE users "+test.clause, test.directives)

			c.Assert(err, qt.ErrorMatches, ".*gh-ost.*primary or unique key.*online_ddl_tool=none.*")
			c.Assert(handled, qt.IsFalse)
			c.Assert(ran, qt.HasLen, 0)
		})
	}
}

func TestExecuteStatement_GhostAcceptsNonUniqueOperations(t *testing.T) {
	tests := []struct {
		name   string
		clause string
	}{
		{name: "ordinary key", clause: "ADD KEY email_idx (email)"},
		{name: "ordinary comment", clause: "ADD /* UNIQUE */ KEY email_idx (email)"},
		{name: "serial is a column name", clause: "MODIFY COLUMN serial BIGINT"},
		{name: "quoted words", clause: "ADD COLUMN `unique` VARCHAR(40) DEFAULT 'PRIMARY KEY'"},
		{name: "foreign key", clause: "ADD CONSTRAINT owner_fk FOREIGN KEY (owner_id) REFERENCES owners (id)"},
		{name: "drop key with column addition", clause: "DROP PRIMARY KEY, ADD COLUMN note TEXT"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var ran []invocation
			e := testExecutor(Config{}, &ran, nil, 0, nil)

			handled, err := e.executeStatement(t.Context(), mysqlConn(), "ALTER TABLE users "+test.clause,
				map[string]string{DirectiveTool: ToolGhost})

			c.Assert(err, qt.IsNil)
			c.Assert(handled, qt.IsTrue)
			c.Assert(ran, qt.HasLen, 1)
		})
	}
}

func TestExecuteStatement_GhostAppendsConfigArgsBeforeExecute(t *testing.T) {
	c := qt.New(t)

	var ran []invocation
	e := testExecutor(Config{Args: []string{"--allow-on-master", "--max-load=Threads_running=25"}}, &ran, nil, 0, nil)

	handled, err := e.executeStatement(execpolicy.With(t.Context(), execpolicy.Policy{Mode: execpolicy.RunSelected}), mysqlConn(),
		"ALTER TABLE users ADD COLUMN bio TEXT",
		map[string]string{DirectiveTool: ToolGhost})

	c.Assert(err, qt.IsNil)
	c.Assert(handled, qt.IsTrue)
	c.Assert(ran[0].args[:6], qt.DeepEquals, []string{
		"--host=db.internal",
		"--port=3307",
		"--user=app",
		"--database=shop",
		"--table=users",
		"--alter=ADD COLUMN bio TEXT",
	})
	requireArgPrefix(t, ran[0].args, "--conf=")
	assertNoArgContains(t, ran[0].args, "secret")
	c.Assert(ran[0].args[len(ran[0].args)-3:], qt.DeepEquals, []string{
		"--allow-on-master",
		"--max-load=Threads_running=25",
		"--execute",
	})
}

func TestExecuteStatement_UserGhostConfSuppressesGeneratedCredential(t *testing.T) {
	c := qt.New(t)

	var ran []invocation
	e := testExecutor(Config{Args: []string{"--conf=/etc/gh-ost.cnf"}}, &ran, nil, 0, nil)

	handled, err := e.executeStatement(execpolicy.With(t.Context(), execpolicy.Policy{Mode: execpolicy.RunSelected}), mysqlConn(),
		"ALTER TABLE users ADD COLUMN bio TEXT",
		map[string]string{DirectiveTool: ToolGhost})

	c.Assert(err, qt.IsNil)
	c.Assert(handled, qt.IsTrue)
	c.Assert(ran, qt.HasLen, 1)
	c.Assert(ran[0].args, qt.Contains, "--conf=/etc/gh-ost.cnf")
	assertNoArgContains(t, ran[0].args, "secret")
}

func TestExecuteStatement_DirectiveWinsOverThreshold(t *testing.T) {
	c := qt.New(t)

	// Config would route through pt-osc on a huge table, but the migration's
	// explicit ghost directive must win, and the row count must not even be
	// consulted.
	var ran []invocation
	e := testExecutor(Config{Tool: ToolPTOSC, ThresholdRows: 10}, &ran, nil, 0, nil)
	e.rowCount = func(context.Context, Conn, string, string) (int64, error) {
		c.Fatal("row count must not be consulted when a directive is present")
		return 0, nil
	}

	handled, err := e.executeStatement(context.Background(), mysqlConn(),
		"ALTER TABLE users ADD COLUMN bio TEXT",
		map[string]string{DirectiveTool: ToolGhost})

	c.Assert(err, qt.IsNil)
	c.Assert(handled, qt.IsTrue)
	c.Assert(ran, qt.HasLen, 1)
	c.Assert(ran[0].binary, qt.Equals, "gh-ost")
}

// gh-ost opens its own connection, so it is held to the TLS the address demands.
func TestExecuteStatement_GhostCarriesTheTLSOfTheAddress(t *testing.T) {
	tests := []struct {
		name  string
		query string
		want  []string
	}{
		{name: "a CA bundle", query: "?ssl-ca=/etc/mysql/my%20ca.pem", want: []string{"--ssl", "--ssl-ca=/etc/mysql/my ca.pem"}},
		{name: "a CA bundle and every check spelled out", query: "?ssl-ca=/ca.pem&ssl-mode=VERIFY_IDENTITY", want: []string{"--ssl", "--ssl-ca=/ca.pem"}},
		{name: "the system's authorities", query: "?tls=true", want: []string{"--ssl"}},
		{name: "the system's authorities by ssl-mode", query: "?ssl-mode=VERIFY_IDENTITY", want: []string{"--ssl"}},
		{name: "encryption alone", query: "?tls=skip-verify", want: []string{"--ssl", "--ssl-allow-insecure"}},
		{name: "encryption alone by ssl-mode", query: "?ssl-mode=REQUIRED", want: []string{"--ssl", "--ssl-allow-insecure"}},
		{name: "no demand", query: ""},
		{name: "TLS where the server has it", query: "?tls=preferred"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var ran []invocation
			e := testExecutor(Config{}, &ran, nil, 0, nil)
			conn := fakeConn{info: catalog.ServerInfo{Dialect: "mysql", URL: "mysql://app@db.internal:3307/shop" + test.query}}

			handled, err := e.executeStatement(context.Background(), conn,
				"ALTER TABLE users ADD COLUMN bio TEXT",
				map[string]string{DirectiveTool: ToolGhost})

			c.Assert(err, qt.IsNil)
			c.Assert(handled, qt.IsTrue)
			c.Assert(ran, qt.HasLen, 1)
			want := []string{
				"--host=db.internal", "--port=3307", "--user=app", "--database=shop", "--table=users", "--alter=ADD COLUMN bio TEXT",
			}
			c.Assert(ran[0].args, qt.DeepEquals, append(append(want, test.want...), "--execute"))
		})
	}
}

// pt-online-schema-change has no TLS setting Ptah can give it, so an address
// that demands TLS is refused, in a dry run too.
func TestExecuteStatement_PTOSCRefusesAnAddressThatDemandsTLS(t *testing.T) {
	directive := map[string]string{DirectiveTool: ToolPTOSC}
	tests := []struct {
		name       string
		config     Config
		directives map[string]string
		query      string
		dryRun     bool
	}{
		{name: "a CA bundle", directives: directive, query: "?ssl-ca=/etc/mysql/ca.pem"},
		{name: "the system's authorities", directives: directive, query: "?tls=true"},
		{name: "the system's authorities by ssl-mode", directives: directive, query: "?ssl-mode=VERIFY_IDENTITY"},
		{name: "encryption alone", directives: directive, query: "?tls=skip-verify"},
		{name: "encryption alone by ssl-mode", directives: directive, query: "?ssl-mode=REQUIRED"},
		{name: "a dry run", directives: directive, query: "?tls=true", dryRun: true},
		{name: "a table over the threshold", config: Config{Tool: ToolPTOSC, ThresholdRows: 10}, query: "?tls=skip-verify"},
		{name: "a table over the threshold in a dry run", config: Config{Tool: ToolPTOSC, ThresholdRows: 10}, query: "?tls=skip-verify", dryRun: true},
		{name: "a table over the threshold and the policy to refuse", config: Config{Tool: ToolPTOSC, ThresholdRows: 10, Fallback: FallbackError}, query: "?tls=true"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var ran []invocation
			e := testExecutor(test.config, &ran, nil, 100, nil).WithDryRun(test.dryRun)
			conn := fakeConn{info: catalog.ServerInfo{Dialect: "mysql", URL: "mysql://app:" + "s3cr%25et%2Fpw" + "@db.internal/shop" + test.query}}

			handled, err := e.executeStatement(context.Background(), conn, "ALTER TABLE users ADD COLUMN bio TEXT", test.directives)

			c.Assert(err, qt.ErrorMatches, "cannot build pt-online-schema-change invocation: the database URL demands TLS, .*"+
				"use gh-ost, .*online_ddl_fallback=plain or with fallback: plain under online_ddl; no ALTER TABLE was applied")
			c.Assert(err, qt.Not(qt.ErrorMatches), ".*s3cr.*")
			c.Assert(handled, qt.IsFalse)
			c.Assert(ran, qt.HasLen, 0)
		})
	}
}

// Neither tool verifies the certificate authority without the host name, so an
// address that asks for exactly that is refused, in a dry run too.
func TestExecuteStatement_ToolsRefuseAnAddressWithoutTheHostName(t *testing.T) {
	tests := []struct {
		name       string
		config     Config
		directives map[string]string
		dryRun     bool
		wantTool   string
	}{
		{name: "gh-ost", directives: map[string]string{DirectiveTool: ToolGhost}, wantTool: "gh-ost"},
		{name: "gh-ost in a dry run", directives: map[string]string{DirectiveTool: ToolGhost}, dryRun: true, wantTool: "gh-ost"},
		{name: "gh-ost for a table over the threshold", config: Config{Tool: ToolGhost, ThresholdRows: 10}, wantTool: "gh-ost"},
		{name: "pt-online-schema-change", directives: map[string]string{DirectiveTool: ToolPTOSC}, wantTool: "pt-online-schema-change"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var ran []invocation
			e := testExecutor(test.config, &ran, nil, 100, nil).WithDryRun(test.dryRun)
			conn := fakeConn{info: catalog.ServerInfo{Dialect: "mysql", URL: "mysql://app:" + "s3cr%25et%2Fpw" + "@db.internal/shop?ssl-ca=/ca.pem&ssl-mode=VERIFY_CA"}}

			handled, err := e.executeStatement(context.Background(), conn, "ALTER TABLE users ADD COLUMN bio TEXT", test.directives)

			c.Assert(err, qt.ErrorMatches, "cannot build "+test.wantTool+" invocation: the database URL leaves out the host name with ssl-mode=VERIFY_CA, .*"+
				"remove ssl-mode and use gh-ost .*online_ddl_fallback=plain or with fallback: plain under online_ddl; no ALTER TABLE was applied")
			c.Assert(err, qt.Not(qt.ErrorMatches), ".*s3cr.*")
			c.Assert(handled, qt.IsFalse)
			c.Assert(ran, qt.HasLen, 0)
		})
	}
}

// The plain ALTER TABLE runs on Ptah's own connection, which follows the TLS of
// the address, so a policy that allows it takes the statement over.
func TestExecuteStatement_ToolsFallBackWithoutTheHostName(t *testing.T) {
	for _, tool := range []string{ToolGhost, ToolPTOSC} {
		t.Run(tool, func(t *testing.T) {
			c := qt.New(t)
			var ran []invocation
			e := testExecutor(Config{Fallback: FallbackPlain}, &ran, nil, 100, nil)
			conn := fakeConn{info: catalog.ServerInfo{Dialect: "mysql", URL: "mysql://app@db.internal/shop?ssl-ca=/ca.pem&ssl-mode=VERIFY_CA"}}

			handled, err := e.executeStatement(context.Background(), conn, "ALTER TABLE users ADD COLUMN bio TEXT",
				map[string]string{DirectiveTool: tool})

			c.Assert(err, qt.IsNil)
			c.Assert(handled, qt.IsFalse)
			c.Assert(ran, qt.HasLen, 0)
		})
	}
}

// The plain ALTER TABLE runs on Ptah's own connection, which follows the TLS of
// the address, so a policy that allows it takes the statement over.
func TestExecuteStatement_PTOSCFallsBackWhereTheAddressDemandsTLS(t *testing.T) {
	directive := map[string]string{DirectiveTool: ToolPTOSC, DirectiveFallback: FallbackPlain}
	tests := []struct {
		name       string
		config     Config
		directives map[string]string
		dryRun     bool
	}{
		{name: "the directive", directives: directive},
		{name: "the directive in a dry run", directives: directive, dryRun: true},
		{name: "the configuration", config: Config{Fallback: FallbackPlain}, directives: map[string]string{DirectiveTool: ToolPTOSC}},
		{name: "a table over the threshold", config: Config{Tool: ToolPTOSC, ThresholdRows: 10, Fallback: FallbackPlain}},
		{name: "a table over the threshold and the directive", config: Config{Tool: ToolPTOSC, ThresholdRows: 10},
			directives: map[string]string{DirectiveFallback: FallbackPlain}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var ran []invocation
			e := testExecutor(test.config, &ran, nil, 100, nil).WithDryRun(test.dryRun)
			conn := fakeConn{info: catalog.ServerInfo{Dialect: "mysql", URL: "mysql://app@db.internal/shop?ssl-ca=/etc/mysql/ca.pem"}}

			handled, err := e.executeStatement(context.Background(), conn, "ALTER TABLE users ADD COLUMN bio TEXT", test.directives)

			c.Assert(err, qt.IsNil)
			c.Assert(handled, qt.IsFalse)
			c.Assert(ran, qt.HasLen, 0)
		})
	}
}

func TestExecuteStatement_PTOSCRejectsCommaInIdentifier(t *testing.T) {
	c := qt.New(t)

	var ran []invocation
	e := testExecutor(Config{}, &ran, nil, 0, nil)

	// A backtick-quoted table name with a comma would smuggle extra DSN keys
	// into pt-osc's comma-delimited --execute spec; refuse instead.
	_, err := e.executeStatement(context.Background(), mysqlConn(),
		"ALTER TABLE `evil,u=attacker,F=/tmp/x.cnf` ADD COLUMN a INT",
		map[string]string{DirectiveTool: ToolPTOSC})

	c.Assert(err, qt.ErrorMatches, ".*cannot receive a table containing a comma.*")
	c.Assert(ran, qt.HasLen, 0)
}

func TestExecuteStatement_PTOSCAcceptsCommaInPasswordWithoutArgvLeak(t *testing.T) {
	c := qt.New(t)

	var ran []invocation
	e := testExecutor(Config{}, &ran, nil, 0, nil)
	conn := fakeConn{info: catalog.ServerInfo{Dialect: "mysql", URL: "mysql://app:se,cret@db:3306/shop"}}

	handled, err := e.executeStatement(context.Background(), conn,
		"ALTER TABLE users ADD COLUMN a INT",
		map[string]string{DirectiveTool: ToolPTOSC})

	c.Assert(err, qt.IsNil)
	c.Assert(handled, qt.IsTrue)
	c.Assert(ran, qt.HasLen, 1)
	spec := requirePTOSCSpec(t, ran[0].args)
	assertNoArgContains(t, ran[0].args, "se,cret")
	_, hasPassword := ptoscDSNValue(spec, "p")
	c.Assert(hasPassword, qt.IsFalse)
	defaultsFile, ok := ptoscDSNValue(spec, "F")
	c.Assert(ok, qt.IsTrue)
	requireCredentialFileRemoved(t, defaultsFile)
}

func TestExecuteStatement_UserPTOSCCredentialsSuppressGeneratedCredential(t *testing.T) {
	tests := []struct {
		name string
		args []string
	}{
		{name: "defaults-file", args: []string{"--defaults-file=/etc/my.cnf"}},
		{name: "dsn-password-key", args: []string{"h=ignored,p=user-secret"}},
		{name: "dsn-defaults-file-key", args: []string{"h=ignored,F=/etc/my.cnf"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			var ran []invocation
			e := testExecutor(Config{Args: tt.args}, &ran, nil, 0, nil)
			// #nosec G101 -- fixture URL with a made-up password, not a credential
			conn := fakeConn{info: catalog.ServerInfo{Dialect: "mysql", URL: "mysql://app:ptah-password@db:3306/shop"}}

			handled, err := e.executeStatement(execpolicy.With(t.Context(), execpolicy.Policy{Mode: execpolicy.RunSelected}), conn,
				"ALTER TABLE users ADD COLUMN a INT",
				map[string]string{DirectiveTool: ToolPTOSC})

			c.Assert(err, qt.IsNil)
			c.Assert(handled, qt.IsTrue)
			c.Assert(ran, qt.HasLen, 1)
			spec := ran[0].args[len(ran[0].args)-1]
			c.Assert(spec, qt.Contains, "h=db,P=3306,u=app,D=shop,t=users")
			assertNoArgContains(t, ran[0].args, "ptah-password")
			_, hasPassword := ptoscDSNValue(spec, "p")
			c.Assert(hasPassword, qt.IsFalse)
			_, hasDefaultsFile := ptoscDSNValue(spec, "F")
			c.Assert(hasDefaultsFile, qt.IsFalse)
		})
	}
}

func TestValidateDirectives(t *testing.T) {
	c := qt.New(t)

	e := New(Config{})
	c.Assert(e.ValidateDirectives(nil), qt.IsNil)
	c.Assert(e.ValidateDirectives(map[string]string{DirectiveTool: ToolGhost}), qt.IsNil)
	c.Assert(e.ValidateDirectives(map[string]string{DirectiveTool: ToolPTOSC}), qt.IsNil)
	c.Assert(e.ValidateDirectives(map[string]string{DirectiveTool: DirectiveNone}), qt.IsNil)
	c.Assert(e.ValidateDirectives(map[string]string{DirectiveFallback: FallbackError}), qt.IsNil)
	c.Assert(e.ValidateDirectives(map[string]string{DirectiveFallback: FallbackPlain}), qt.IsNil)
	c.Assert(e.ValidateDirectives(map[string]string{"unrelated": "x"}), qt.IsNil)
	c.Assert(e.ValidateDirectives(map[string]string{DirectiveTool: "goste"}),
		qt.ErrorMatches, `unknown online_ddl_tool directive value "goste".*`)
	c.Assert(e.ValidateDirectives(map[string]string{DirectiveFallback: "warn"}),
		qt.ErrorMatches, `unknown online_ddl_fallback directive value "warn".*`)
}

func TestExecuteStatement_MissingBinaryFallbackPolicy(t *testing.T) {
	tests := []struct {
		name       string
		cfg        Config
		directives map[string]string
		rows       int64
		wantErr    string
		wantWarn   bool
	}{
		{
			name:       "explicit directive defaults to error",
			directives: map[string]string{DirectiveTool: ToolGhost},
			wantErr:    `online-DDL tool gh-ost unavailable for table users: executable file not found in \$PATH; no ALTER TABLE was applied`,
		},
		{
			name:       "explicit directive can opt into plain fallback",
			cfg:        Config{Fallback: FallbackError},
			directives: map[string]string{DirectiveTool: ToolGhost, DirectiveFallback: FallbackPlain},
			wantWarn:   true,
		},
		{
			name:     "threshold routing defaults to plain fallback",
			cfg:      Config{Tool: ToolGhost, ThresholdRows: 1000},
			rows:     1000,
			wantWarn: true,
		},
		{
			name:    "threshold routing can opt into error fallback",
			cfg:     Config{Tool: ToolGhost, ThresholdRows: 1000, Fallback: FallbackError},
			rows:    1000,
			wantErr: `online-DDL tool gh-ost unavailable for table users: executable file not found in \$PATH; no ALTER TABLE was applied`,
		},
		{
			name:       "config plain fallback overrides explicit directive default",
			cfg:        Config{Fallback: FallbackPlain},
			directives: map[string]string{DirectiveTool: ToolGhost},
			wantWarn:   true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			var buf bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&buf, nil))
			var ran []invocation
			e := testExecutor(tt.cfg, &ran, errors.New("executable file not found in $PATH"), tt.rows, nil).WithLogger(logger)

			handled, err := e.executeStatement(context.Background(), mysqlConn(),
				"ALTER TABLE users ADD COLUMN a INT", tt.directives)

			if tt.wantErr != "" {
				c.Assert(err, qt.ErrorMatches, tt.wantErr)
			} else {
				c.Assert(err, qt.IsNil)
			}
			c.Assert(handled, qt.IsFalse)
			c.Assert(ran, qt.HasLen, 0)
			if tt.wantWarn {
				c.Assert(buf.String(), qt.Contains, "unavailable on PATH")
				c.Assert(buf.String(), qt.Contains, "executable file not found in $PATH",
					qt.Commentf("the underlying lookPath error is surfaced"))
			} else {
				c.Assert(buf.String(), qt.Not(qt.Contains), "falling back to a plain ALTER TABLE")
			}
		})
	}
}

func TestExecuteStatement_RowCountFailureFallbackPolicy(t *testing.T) {
	tests := []struct {
		name       string
		cfg        Config
		directives map[string]string
		wantErr    string
		wantWarn   bool
	}{
		{
			name:     "threshold default falls through",
			cfg:      Config{Tool: ToolGhost, ThresholdRows: 1},
			wantWarn: true,
		},
		{
			name:    "config error aborts",
			cfg:     Config{Tool: ToolGhost, ThresholdRows: 1, Fallback: FallbackError},
			wantErr: `online-DDL row-count check failed for table users: information_schema unavailable; no ALTER TABLE was applied`,
		},
		{
			name:       "directive error aborts",
			cfg:        Config{Tool: ToolGhost, ThresholdRows: 1},
			directives: map[string]string{DirectiveFallback: FallbackError},
			wantErr:    `online-DDL row-count check failed for table users: information_schema unavailable; no ALTER TABLE was applied`,
		},
		{
			name:       "directive plain overrides config error",
			cfg:        Config{Tool: ToolGhost, ThresholdRows: 1, Fallback: FallbackError},
			directives: map[string]string{DirectiveFallback: FallbackPlain},
			wantWarn:   true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			var buf bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&buf, nil))
			var ran []invocation
			e := testExecutor(tt.cfg, &ran, nil, 0, errors.New("information_schema unavailable")).WithLogger(logger)

			handled, err := e.executeStatement(context.Background(), mysqlConn(),
				"ALTER TABLE users ADD COLUMN a INT", tt.directives)

			if tt.wantErr != "" {
				c.Assert(err, qt.ErrorMatches, tt.wantErr)
			} else {
				c.Assert(err, qt.IsNil)
			}
			c.Assert(handled, qt.IsFalse)
			c.Assert(ran, qt.HasLen, 0)
			if tt.wantWarn {
				c.Assert(buf.String(), qt.Contains, "row-count check failed")
			} else {
				c.Assert(buf.String(), qt.Not(qt.Contains), "row-count check failed")
			}
		})
	}
}

func TestExecuteStatement_DirectiveRoutesThroughPTOSC(t *testing.T) {
	c := qt.New(t)

	var ran []invocation
	e := testExecutor(Config{Args: []string{"--max-lag=5"}}, &ran, nil, 0, nil)

	handled, err := e.executeStatement(execpolicy.With(t.Context(), execpolicy.Policy{Mode: execpolicy.RunSelected}), mysqlConn(),
		"ALTER TABLE users MODIFY COLUMN bio VARCHAR(500)",
		map[string]string{DirectiveTool: ToolPTOSC})

	c.Assert(err, qt.IsNil)
	c.Assert(handled, qt.IsTrue)
	c.Assert(ran, qt.HasLen, 1)
	c.Assert(ran[0].binary, qt.Equals, "pt-online-schema-change")
	c.Assert(ran[0].args[:3], qt.DeepEquals, []string{
		"--alter", "MODIFY COLUMN bio VARCHAR(500)",
		"--max-lag=5",
	})
	c.Assert(ran[0].args[3], qt.Equals, "--execute")
	spec := ran[0].args[4]
	c.Assert(spec, qt.Contains, "h=db.internal,P=3307,u=app,D=shop,t=users")
	c.Assert(spec, qt.Not(qt.Contains), ",p=secret")
	defaultsFile, ok := ptoscDSNValue(spec, "F")
	c.Assert(ok, qt.IsTrue)
	assertNoArgContains(t, ran[0].args, "secret")
	requireCredentialFileRemoved(t, defaultsFile)
}

func TestExecuteStatement_DirectiveNoneOptsOutOfAutoRouting(t *testing.T) {
	c := qt.New(t)

	var ran []invocation
	e := testExecutor(Config{Tool: ToolGhost, ThresholdRows: 10}, &ran, nil, 1_000_000, nil)

	handled, err := e.executeStatement(context.Background(), mysqlConn(),
		"ALTER TABLE users ADD COLUMN bio TEXT",
		map[string]string{DirectiveTool: DirectiveNone})

	c.Assert(err, qt.IsNil)
	c.Assert(handled, qt.IsFalse)
	c.Assert(ran, qt.HasLen, 0)
}

func TestExecuteStatement_UnknownDirectiveValueIsAnError(t *testing.T) {
	c := qt.New(t)

	var ran []invocation
	e := testExecutor(Config{}, &ran, nil, 0, nil)

	_, err := e.executeStatement(context.Background(), mysqlConn(),
		"ALTER TABLE users ADD COLUMN bio TEXT",
		map[string]string{DirectiveTool: "goose"})

	c.Assert(err, qt.ErrorMatches, `unknown online_ddl_tool directive value "goose".*`)
	c.Assert(ran, qt.HasLen, 0)
}

func TestExecuteStatement_ThresholdAutoRouting(t *testing.T) {
	c := qt.New(t)

	cfg := Config{Tool: ToolGhost, ThresholdRows: 1000}

	// At/above the threshold: routed.
	var ran []invocation
	e := testExecutor(cfg, &ran, nil, 1000, nil)
	handled, err := e.executeStatement(context.Background(), mysqlConn(),
		"ALTER TABLE users ADD COLUMN bio TEXT", nil)
	c.Assert(err, qt.IsNil)
	c.Assert(handled, qt.IsTrue)
	c.Assert(ran, qt.HasLen, 1)

	// Below the threshold: plain ALTER.
	ran = nil
	e = testExecutor(cfg, &ran, nil, 999, nil)
	handled, err = e.executeStatement(context.Background(), mysqlConn(),
		"ALTER TABLE users ADD COLUMN bio TEXT", nil)
	c.Assert(err, qt.IsNil)
	c.Assert(handled, qt.IsFalse)
	c.Assert(ran, qt.HasLen, 0)

	// Row-count estimate broken: threshold routing defaults to plain fallback.
	ran = nil
	e = testExecutor(cfg, &ran, nil, 0, errors.New("information_schema unavailable"))
	handled, err = e.executeStatement(context.Background(), mysqlConn(),
		"ALTER TABLE users ADD COLUMN bio TEXT", nil)
	c.Assert(err, qt.IsNil)
	c.Assert(handled, qt.IsFalse)
	c.Assert(ran, qt.HasLen, 0)
}

func TestExecuteStatement_NonAlterAndNonMySQLPassThrough(t *testing.T) {
	c := qt.New(t)

	var ran []invocation
	e := testExecutor(Config{Tool: ToolGhost, ThresholdRows: 1}, &ran, nil, 1_000_000, nil)

	// Non-ALTER statements never route.
	handled, err := e.executeStatement(context.Background(), mysqlConn(),
		"CREATE TABLE t (id INT)", nil)
	c.Assert(err, qt.IsNil)
	c.Assert(handled, qt.IsFalse)

	// Non-MySQL dialects never route, even with an explicit directive.
	pg := fakeConn{info: catalog.ServerInfo{Dialect: "postgres", URL: "postgres://app@db/shop"}}
	handled, err = e.executeStatement(context.Background(), pg,
		"ALTER TABLE users ADD COLUMN bio TEXT",
		map[string]string{DirectiveTool: ToolGhost})
	c.Assert(err, qt.IsNil)
	c.Assert(handled, qt.IsFalse)

	c.Assert(ran, qt.HasLen, 0)
}

func TestExecuteStatement_ExplicitMissingBinaryAbortsByDefault(t *testing.T) {
	c := qt.New(t)

	var ran []invocation
	e := testExecutor(Config{}, &ran, errors.New("executable file not found in $PATH"), 0, nil)

	handled, err := e.executeStatement(context.Background(), mysqlConn(),
		"ALTER TABLE users ADD COLUMN bio TEXT",
		map[string]string{DirectiveTool: ToolGhost})

	c.Assert(err, qt.ErrorMatches, `online-DDL tool gh-ost unavailable for table users: executable file not found in \$PATH; no ALTER TABLE was applied`)
	c.Assert(handled, qt.IsFalse)
	c.Assert(ran, qt.HasLen, 0)
}

func TestExecuteStatement_SchemaQualifiedTableOverridesDatabase(t *testing.T) {
	c := qt.New(t)

	var ran []invocation
	e := testExecutor(Config{}, &ran, nil, 0, nil)

	handled, err := e.executeStatement(context.Background(), mysqlConn(),
		"ALTER TABLE analytics.events ADD COLUMN a INT",
		map[string]string{DirectiveTool: ToolGhost})

	c.Assert(err, qt.IsNil)
	c.Assert(handled, qt.IsTrue)
	c.Assert(ran[0].args, qt.Contains, "--database=analytics")
	c.Assert(ran[0].args, qt.Contains, "--table=events")
}

func TestExecuteStatement_ToolFailureAbortsMigration(t *testing.T) {
	c := qt.New(t)

	e := New(Config{})
	e.lookPath = func(string) (string, error) { return "/bin/gh-ost", nil }
	e.run = func(context.Context, string, []string) error { return errors.New("exit status 1") }

	_, err := e.executeStatement(context.Background(), mysqlConn(),
		"ALTER TABLE users ADD COLUMN bio TEXT",
		map[string]string{DirectiveTool: ToolGhost})

	c.Assert(err, qt.ErrorMatches, "online-DDL tool gh-ost failed for table users: exit status 1")
}

func TestExecuteStatement_CredentialFileCleanedAfterCancellation(t *testing.T) {
	c := qt.New(t)

	ctx, cancel := context.WithCancel(context.Background())
	var credentialFile string
	e := New(Config{})
	e.lookPath = func(string) (string, error) { return "/bin/gh-ost", nil }
	e.run = func(ctx context.Context, _ string, args []string) error {
		credentialFile = requireArgPrefix(t, args, "--conf=")
		cancel()
		return ctx.Err()
	}

	_, err := e.executeStatement(ctx, mysqlConn(),
		"ALTER TABLE users ADD COLUMN bio TEXT",
		map[string]string{DirectiveTool: ToolGhost})

	c.Assert(err, qt.ErrorIs, context.Canceled)
	c.Assert(err, qt.ErrorMatches, "online-DDL tool gh-ost failed for table users: context canceled[.] Check table users .*")
	requireCredentialFileRemoved(t, credentialFile)
}

func TestExecuteStatement_DryRunHandlesWithoutRunning(t *testing.T) {
	c := qt.New(t)

	var ran []invocation
	tmpDir := t.TempDir()
	t.Setenv("TMPDIR", tmpDir)
	e := testExecutor(Config{}, &ran, nil, 0, nil).WithDryRun(true)

	handled, err := e.executeStatement(context.Background(), mysqlConn(),
		"ALTER TABLE users ADD COLUMN bio TEXT",
		map[string]string{DirectiveTool: ToolGhost})

	c.Assert(err, qt.IsNil)
	c.Assert(handled, qt.IsTrue, qt.Commentf("dry-run must not fall through to the writer either"))
	c.Assert(ran, qt.HasLen, 0)
	entries, err := os.ReadDir(tmpDir)
	c.Assert(err, qt.IsNil)
	c.Assert(entries, qt.HasLen, 0, qt.Commentf("dry-run must not materialize credential files"))
}

func TestMySQLDefaultsFileContent(t *testing.T) {
	c := qt.New(t)

	// #nosec G101 -- fixture password exercises escaping, not a credential
	content, err := mysqlDefaultsFileContent(DSN{User: `app"user`, Password: `sec\ret"`})

	c.Assert(err, qt.IsNil)
	c.Assert(content, qt.Equals, `[client]
user="app\"user"
password="sec\\ret\""
`)

	_, err = mysqlDefaultsFileContent(DSN{User: "app", Password: "sec\nret"})
	c.Assert(err, qt.ErrorMatches, "invalid MySQL password for online-DDL credential file: value contains a control character")
}

func TestExecuteStatement_EmptyPasswordOmitsPasswordArg(t *testing.T) {
	c := qt.New(t)

	var ran []invocation
	e := testExecutor(Config{}, &ran, nil, 0, nil)
	conn := fakeConn{info: catalog.ServerInfo{Dialect: "mariadb", URL: "mariadb://root@localhost:3306/shop"}}

	handled, err := e.executeStatement(context.Background(), conn,
		"ALTER TABLE users ADD COLUMN bio TEXT",
		map[string]string{DirectiveTool: ToolGhost})

	c.Assert(err, qt.IsNil)
	c.Assert(handled, qt.IsTrue)
	for _, arg := range ran[0].args {
		c.Assert(strings.HasPrefix(arg, "--password"), qt.IsFalse)
		c.Assert(strings.HasPrefix(arg, "--conf"), qt.IsFalse)
	}
}

// TestExecuteStatement_RunsRealFakeBinary exercises the production LookPath
// and CommandRunner against a fake gh-ost on PATH that records its argv.
func TestExecuteStatement_RunsRealFakeBinary(t *testing.T) {
	testutils.SkipWithoutPOSIXShell(t)
	c := qt.New(t)

	dir := t.TempDir()
	argsFile := filepath.Join(dir, "args.txt")
	// Quote the redirection target: t.TempDir() paths can contain spaces.
	script := fmt.Sprintf("#!/bin/sh\nprintf '%%s\\n' \"$@\" > \"%s\"\n", argsFile)
	binPath := filepath.Join(dir, "gh-ost")
	c.Assert(os.WriteFile(binPath, []byte(script), 0o600), qt.IsNil)
	c.Assert(os.Chmod(binPath, 0o700), qt.IsNil)
	t.Setenv("PATH", dir)

	e := New(Config{})
	handled, err := e.executeStatement(context.Background(), mysqlConn(),
		"ALTER TABLE users ADD COLUMN bio TEXT",
		map[string]string{DirectiveTool: ToolGhost})

	c.Assert(err, qt.IsNil)
	c.Assert(handled, qt.IsTrue)

	recorded, err := os.ReadFile(argsFile)
	c.Assert(err, qt.IsNil)
	recordedArgs := strings.Split(strings.TrimSpace(string(recorded)), "\n")
	c.Assert(recordedArgs[:6], qt.DeepEquals, []string{
		"--host=db.internal",
		"--port=3307",
		"--user=app",
		"--database=shop",
		"--table=users",
		"--alter=ADD COLUMN bio TEXT",
	})
	confPath := requireArgPrefix(t, recordedArgs, "--conf=")
	assertNoArgContains(t, recordedArgs, "secret")
	requireCredentialFileRemoved(t, confPath)
	c.Assert(recordedArgs[len(recordedArgs)-1], qt.Equals, "--execute")
}

func TestExecuteStatement_RunsRealFakePTOSCBinaryWithoutPasswordArgv(t *testing.T) {
	testutils.SkipWithoutPOSIXShell(t)
	c := qt.New(t)

	dir := t.TempDir()
	argsFile := filepath.Join(dir, "args.txt")
	script := fmt.Sprintf("#!/bin/sh\nprintf '%%s\\n' \"$@\" > \"%s\"\n", argsFile)
	binPath := filepath.Join(dir, "pt-online-schema-change")
	c.Assert(os.WriteFile(binPath, []byte(script), 0o600), qt.IsNil)
	c.Assert(os.Chmod(binPath, 0o700), qt.IsNil)
	t.Setenv("PATH", dir)

	e := New(Config{})
	handled, err := e.executeStatement(context.Background(), mysqlConn(),
		"ALTER TABLE users ADD COLUMN bio TEXT",
		map[string]string{DirectiveTool: ToolPTOSC})

	c.Assert(err, qt.IsNil)
	c.Assert(handled, qt.IsTrue)

	recorded, err := os.ReadFile(argsFile)
	c.Assert(err, qt.IsNil)
	recordedArgs := strings.Split(strings.TrimSpace(string(recorded)), "\n")
	c.Assert(recordedArgs[:3], qt.DeepEquals, []string{"--alter", "ADD COLUMN bio TEXT", "--execute"})
	spec := recordedArgs[3]
	c.Assert(spec, qt.Contains, "h=db.internal,P=3307,u=app,D=shop,t=users")
	c.Assert(spec, qt.Not(qt.Contains), ",p=secret")
	assertNoArgContains(t, recordedArgs, "secret")
	defaultsFile, ok := ptoscDSNValue(spec, "F")
	c.Assert(ok, qt.IsTrue)
	requireCredentialFileRemoved(t, defaultsFile)
}

// ClaimsStatement answers "would you take this over" with the same head of the
// decision ExecuteStatement uses, so the two cannot drift. The row threshold is
// deliberately outside it: asking the question must not query the server, so a
// configured executor claims an eligible ALTER without measuring the table.
func TestClaimsStatement(t *testing.T) {
	t.Parallel()

	postgres := fakeConn{info: catalog.ServerInfo{Dialect: "postgres", URL: "postgres://app@db/shop"}}
	const alter = "ALTER TABLE shop.orders ADD COLUMN note TEXT"

	tests := []struct {
		name       string
		cfg        Config
		conn       fakeConn
		statement  string
		directives map[string]string
		want       bool
	}{
		{
			name:      "nothing configured and no directive",
			conn:      mysqlConn(),
			statement: alter,
			want:      false,
		},
		{
			name:       "a directive names a tool",
			conn:       mysqlConn(),
			statement:  alter,
			directives: map[string]string{DirectiveTool: ToolGhost},
			want:       true,
		},
		{
			name:       "a directive switches routing off",
			cfg:        Config{Tool: ToolPTOSC, ThresholdRows: 10},
			conn:       mysqlConn(),
			statement:  alter,
			directives: map[string]string{DirectiveTool: DirectiveNone},
			want:       false,
		},
		{
			name:      "configured, and the statement is eligible",
			cfg:       Config{Tool: ToolPTOSC, ThresholdRows: 10},
			conn:      mysqlConn(),
			statement: alter,
			want:      true,
		},
		{
			name:      "configured, and the statement is not an ALTER",
			cfg:       Config{Tool: ToolPTOSC, ThresholdRows: 10},
			conn:      mysqlConn(),
			statement: "INSERT INTO shop.orders (id) VALUES (1)",
			want:      false,
		},
		{
			name:      "configured, and the server is not MySQL",
			cfg:       Config{Tool: ToolPTOSC, ThresholdRows: 10},
			conn:      postgres,
			statement: alter,
			want:      false,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)
			var ran []invocation
			executor := testExecutor(test.cfg, &ran, nil, 0, nil)

			c.Assert(executor.claimsStatement(test.conn, test.statement, test.directives), qt.Equals, test.want)
			c.Assert(ran, qt.HasLen, 0)
		})
	}
}

func TestExecuteStatement_CommentsInTheTarget(t *testing.T) {
	tests := []struct {
		name, stmt string
		directives map[string]string
	}{
		{name: "before TABLE", stmt: "ALTER /* large */ TABLE u ADD COLUMN x int", directives: map[string]string{DirectiveTool: ToolGhost}},
		{name: "before the table name", stmt: "ALTER TABLE /* large */ u ADD COLUMN x int", directives: map[string]string{DirectiveTool: ToolGhost}},
		{name: "row threshold", stmt: "ALTER TABLE /* large */ u ADD COLUMN x int"},
		{name: "qualified", stmt: "ALTER TABLE shop /* large */ . `u` ADD COLUMN x int"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var ran []invocation
			e := testExecutor(Config{Tool: ToolGhost, ThresholdRows: 100}, &ran, nil, 900, nil)
			handled, err := e.executeStatement(c.Context(), mysqlConn(), test.stmt, test.directives)
			c.Assert(err, qt.IsNil)
			c.Assert(handled, qt.IsTrue)
			c.Assert(ran, qt.HasLen, 1)
			c.Assert(ran[0].args, qt.Contains, "--table=u")
			c.Assert(ran[0].args, qt.Contains, "--alter=ADD COLUMN x int")
		})
	}
}

func TestExecuteStatement_ExplicitToolRequiresReadableTarget(t *testing.T) {
	c := qt.New(t)
	var ran []invocation
	e := testExecutor(Config{}, &ran, nil, 0, nil)
	_, err := e.executeStatement(c.Context(), mysqlConn(), "ALTER TABLE /* unknown */ .x ADD COLUMN a int", map[string]string{DirectiveTool: ToolGhost})
	c.Assert(err, qt.ErrorMatches, "cannot read the ALTER TABLE target and clause for online_ddl_tool")
	c.Assert(ran, qt.HasLen, 0)
}

func TestExecuteStatement_ExecutableHeader(t *testing.T) {
	tests := []struct{ name, stmt string }{
		{name: "conditional keyword", stmt: "ALTER /*!40101 TABLE */ u ADD COLUMN x int"},
		{name: "conditional schema", stmt: "ALTER TABLE /*!80000 shop. */ u ADD COLUMN x int"},
		{name: "conditional name", stmt: "ALTER TABLE shop /*!80000 .u */ ADD COLUMN x int"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var ran []invocation
			e := testExecutor(Config{}, &ran, nil, 0, nil)
			_, err := e.executeStatement(c.Context(), mysqlConn(), test.stmt, map[string]string{DirectiveTool: ToolGhost})
			c.Assert(err, qt.ErrorMatches, "cannot read the ALTER TABLE target and clause for online_ddl_tool")
			c.Assert(ran, qt.HasLen, 0)
		})
	}
}

func TestAlterTable_ExecutableClause(t *testing.T) {
	tests := []struct{ dialect, clause string }{
		{dialect: "mysql", clause: "/*!80000 ADD COLUMN x int, */ ADD COLUMN y int"},
		{dialect: "mariadb", clause: "/*M!100300 ADD COLUMN x int, */ ADD COLUMN y int"},
	}
	for _, test := range tests {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)
			target, ok := alterTable("ALTER TABLE u "+test.clause, test.dialect)
			c.Assert(ok, qt.IsTrue)
			c.Assert(target.Table, qt.Equals, "u")
			c.Assert(target.Clause, qt.Equals, test.clause)
		})
	}
}

func TestOnlineDDLArgsNeedPermissionAtExecution(t *testing.T) {
	for _, tool := range []string{ToolGhost, ToolPTOSC} {
		t.Run(tool, func(t *testing.T) {
			c := qt.New(t)
			var ran []invocation
			e := testExecutor(Config{Args: []string{"--verbose"}}, &ran, nil, 0, nil)
			ctx := execpolicy.With(t.Context(), execpolicy.Policy{Mode: execpolicy.Refuse})
			_, err := e.executeStatement(ctx, mysqlConn(), "ALTER TABLE users ADD COLUMN bio TEXT", map[string]string{DirectiveTool: tool})
			c.Assert(err, qt.ErrorIs, execpolicy.ErrRefused)
			c.Assert(err.Error(), qt.Contains, "ptah.yaml online_ddl.args")
			c.Assert(ran, qt.HasLen, 0)
		})
	}
}

func TestThresholdReportsPlainAlter(t *testing.T) {
	c := qt.New(t)
	var output bytes.Buffer
	var ran []invocation
	e := testExecutor(Config{Tool: ToolPTOSC, ThresholdRows: 55}, &ran, nil, 4, nil).WithLogger(slog.New(slog.NewTextHandler(&output, nil)))
	handled, err := e.executeStatement(t.Context(), mysqlConn(), "ALTER TABLE users ADD COLUMN bio TEXT", nil)
	c.Assert(err, qt.IsNil)
	c.Assert(handled, qt.IsFalse)
	c.Assert(output.String(), qt.Contains, "rows=4")
	c.Assert(output.String(), qt.Contains, "threshold=55")
}
