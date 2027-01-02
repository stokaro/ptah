//go:build integration

package passworddisplay_test

import (
	"encoding/json"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"ptah.run/internal/clirun"
	"ptah.run/internal/providercatalog"
)

// refused is the address nothing listens on. A run against it reaches every
// message a connection can fail with.
const refused = "127.0.0.1:1"

// addressForm is one way to write an address that holds the password.
type addressForm struct {
	name    string
	address string
}

// addressForms are the forms an address can hold the password in, each reaching a
// different reader of it: net/url, the driver's DSN parser, or a driver that
// connects and fails.
var addressForms = []addressForm{
	{name: "PostgreSQL URL", address: "postgres://app:" + password + "@" + refused + "/shop"},
	{name: "PostgreSQL URL, escaped", address: "postgres://app:" + url.QueryEscape(password) + "@" + refused + "/shop"},
	{name: "MySQL URL", address: "mysql://app:" + password + "@" + refused + "/shop"},
	{name: "MariaDB URL", address: "mariadb://app:" + password + "@" + refused + "/shop"},
	{name: "SQL Server URL", address: "sqlserver://app:" + password + "@" + refused + "?database=shop"},
	{name: "Oracle URL", address: "oracle://app:" + password + "@" + refused + "/shop"},
	{name: "ClickHouse URL", address: "clickhouse://app:" + password + "@" + refused + "/shop"},
	{name: "libsql URL", address: "libsql://app:" + password + "@" + refused},
	{name: "Spanner URL", address: "spanner://app:" + password + "@" + refused + "/shop"},
	{name: "YDB URL", address: "ydb://app:" + password + "@" + refused + "/local"},
	{name: "MongoDB URL", address: "mongodb://app:" + password + "@" + refused + "/shop"},
	{name: "MongoDB SRV URL", address: "mongodb+srv://app:" + password + "@cluster.invalid/shop"},
	{name: "MongoDB seed list", address: "mongodb://app:" + password + "@" + refused + ",[::1]:1/shop"},
	{name: "a scheme nothing serves", address: "db2://app:" + password + "@" + refused + "/shop"},
	{name: "MySQL tcp", address: "mysql://app:" + password + "@tcp(" + refused + ")/shop"},
	{name: "MariaDB tcp", address: "mariadb://app:" + password + "@tcp(" + refused + ")/shop"},
	{name: "maria tcp", address: "maria://app:" + password + "@tcp(" + refused + ")/shop"},
	{name: "MySQL unix", address: "mysql://app:" + password + "@unix(/tmp/absent.sock)/shop"},
	{name: "MySQL socket URL", address: "mysql+unix://app:" + password + "@/tmp/absent.sock?database=shop"},
	{name: "MySQL tcp with no database", address: "mysql://app:" + password + "@tcp(" + refused + ")"},
	{name: "MySQL tcp that does not close", address: "mysql://app:" + password + "@tcp(" + refused + "/shop"},
	{name: "MySQL tcp with a parameter the driver refuses", address: "mysql://app:" + password + "@tcp(" + refused + ")/shop?parseTime=maybe"},
	{name: "DSN", address: "app:" + password + "@tcp(" + refused + ")/shop"},
	{name: "DSN with a user net/url refuses as a scheme", address: "my_app:" + password + "@tcp(" + refused + ")/shop"},
	{name: "DSN with no network", address: "app:" + password + "@/shop"},
	{name: "a port that is not a number", address: "postgres://app:" + password + "@127.0.0.1:54x2/shop"},
	{name: "a host net/url refuses", address: "postgres://app:" + password + "@bad^host/shop"},
	{name: "a query that does not parse", address: "postgres://app:" + password + "@" + refused + "/shop?x=%zz"},
	{name: "a password and no host", address: "postgres://app:" + password},
	{name: "PostgreSQL password parameter", address: "postgres://" + refused + "/shop?password=" + url.QueryEscape(password)},
	{name: "PostgreSQL sslpassword and a mode pgx refuses", address: "postgres://" + refused + "/shop?sslpassword=" + url.QueryEscape(password) + "&sslmode=bogus"},
	{name: "PostgreSQL sslkey pgx cannot open", address: "postgres://" + refused + "/shop?sslcert=/absent&sslkey=" + url.QueryEscape(password)},
	{name: "SQL Server password parameter", address: "sqlserver://" + refused + "?database=shop&password=" + url.QueryEscape(password)},
	{name: "ClickHouse password parameter", address: "clickhouse://" + refused + "/shop?password=" + url.QueryEscape(password)},
	{name: "libsql authToken", address: "libsql://" + refused + "?authToken=" + url.QueryEscape(password)},
	{name: "Oracle wallet password", address: "oracle://" + refused + "/shop?WALLET%20PASSWORD=" + url.QueryEscape(password)},
	{name: "Oracle token", address: "oracle://" + refused + "/shop?TOKEN=" + url.QueryEscape(password)},
	{name: "YDB token", address: "ydb://" + refused + "/local?token=" + url.QueryEscape(password)},
	{name: "libpq keywords", address: "host=127.0.0.1 port=1 password='" + password + "' dbname=shop"},
	{name: "libpq keywords with a quote that never closes", address: "host=127.0.0.1 password='" + password},
	{name: "ADO string", address: "server=127.0.0.1;port=1;user id=app;password=" + password + ";database=shop"},
	{name: "ODBC string", address: "odbc:server=127.0.0.1;port=1;uid=app;pwd={" + password + "};database=shop"},
}

// mcpArgs start `ptah mcp` on the address where ADDRESS stands, with database
// inspection allowed so a tool call connects.
var mcpArgs = []string{"mcp", "--workspace", ".", "--dialect", "postgres", "--schema-dir", "models", "--migrations-dir", "native",
	"--database-class", "dev", "--allow-database-inspect", "allow", "--database-url", "ADDRESS"}

// otherDatabase is a second address of a command that wants two of one engine.
// Nothing listens there either, and the command opens the address under test
// first.
const otherDatabase = "postgres://app@127.0.0.1:2/other"

// probes are the forms every command runs with. Each reaches another reader of
// the address: a URL that parses, one that does not, a driver's own DSN, a
// keyword string, and the one engine beside a local SQLite file. The masking
// code they share meets every form in TestEveryFormHidesThePasswordE2E.
var probes = []string{"PostgreSQL URL", "PostgreSQL URL, escaped", "MySQL tcp", "libpq keywords", "libsql authToken"}

// verbs are the commands that name an address, each in the output it can report
// an error in. ADDRESS stands where the address under test goes.
var verbs = []struct {
	name   string
	target clirun.Target
	args   []string
}{
	{name: "db read", target: clirun.Ptah, args: []string{"db", "read", "--db-url", "ADDRESS"}},
	{name: "db capabilities", target: clirun.Ptah, args: []string{"db", "capabilities", "--db-url", "ADDRESS"}},
	{name: "db drop-all", target: clirun.Ptah, args: []string{"db", "drop-all", "--db-url", "ADDRESS", "--dry-run"}},
	{name: "migrations up", target: clirun.Ptah, args: []string{"migrations", "up", "--db-url", "ADDRESS", "--migrations-dir", "native", "--verbose"}},
	{name: "migrations up, JSON", target: clirun.Ptah, args: []string{"migrations", "up", "--db-url", "ADDRESS", "--migrations-dir", "native", "--format=json"}},
	{name: "migrations status, JSON", target: clirun.Ptah, args: []string{"migrations", "status", "--db-url", "ADDRESS", "--migrations-dir", "native", "--format=json"}},
	{name: "migrations down", target: clirun.Ptah, args: []string{"migrations", "down", "--target", "0", "--db-url", "ADDRESS", "--migrations-dir", "native", "--verbose"}},
	{name: "migrations log", target: clirun.Ptah, args: []string{"migrations", "log", "--db-url", "ADDRESS"}},
	{name: "migrations lint", target: clirun.Ptah, args: []string{"migrations", "lint", "--dev-url", "ADDRESS", "--migrations-dir", "migrations", "--latest", "1", "--format", "json"}},
	{name: "migrations validate", target: clirun.Ptah, args: []string{"migrations", "validate", "--dev-url", "ADDRESS", "--migrations-dir", "native"}},
	{name: "migrations generate", target: clirun.Ptah, args: []string{"migrations", "generate", "--db-url", "ADDRESS", "--root-dir", "models", "--migrations-dir", "native"}},
	{name: "schema apply", target: clirun.Ptah, args: []string{"schema", "apply", "--db-url", "ADDRESS", "--root-dir", "models", "--auto-approve", "--format=json"}},
	{name: "schema apply, --to", target: clirun.Ptah, args: []string{"schema", "apply", "--db-url", "sqlite://t.db", "--to", "ADDRESS", "--auto-approve"}},
	{name: "schema plan", target: clirun.Ptah, args: []string{"schema", "plan", "--db-url", "ADDRESS", "--root-dir", "models", "--output", "p.json"}},
	{name: "schema drift, JSON", target: clirun.Ptah, args: []string{"schema", "drift", "--db-url", "ADDRESS", "--root-dir", "models", "--format", "json"}},
	{name: "schema diff", target: clirun.Ptah, args: []string{"schema", "diff", "--from", "ADDRESS", "--to", "schema.sql"}},
	{name: "schema inspect", target: clirun.Ptah, args: []string{"schema", "inspect", "--db-url", "ADDRESS"}},
	{name: "schema test, source", target: clirun.Ptah, args: []string{"schema", "test", "--source-db-url", "ADDRESS", "--db-url", otherDatabase, "--dir", "tests"}},
	{name: "seed", target: clirun.Ptah, args: []string{"seed", "--db-url", "ADDRESS", "--env", "dev", "--seeds-dir", "seeds"}},
	{name: "inference status", target: clirun.Ptah, args: []string{"inference", "status", "--db-url", "ADDRESS", "--spec", "inference.yaml", "--run-id", "r1"}},
	{name: "compat migrate apply", target: clirun.Compat, args: []string{"migrate", "apply", "--url", "ADDRESS", "--dir", "file://migrations"}},
	{name: "compat migrate status", target: clirun.Compat, args: []string{"migrate", "status", "--url", "ADDRESS", "--dir", "file://migrations", "--format", "{{ json . }}"}},
	{name: "compat migrate diff", target: clirun.Compat, args: []string{"migrate", "diff", "x", "--to", "file://schema.sql", "--dev-url", "ADDRESS", "--dir", "file://migrations"}},
	{name: "compat migrate lint", target: clirun.Compat, args: []string{"migrate", "lint", "--dev-url", "ADDRESS", "--latest", "1", "--dir", "file://migrations", "--format", "{{ json . }}"}},
	{name: "compat schema inspect", target: clirun.Compat, args: []string{"schema", "inspect", "--url", "ADDRESS"}},
	{name: "compat schema apply", target: clirun.Compat, args: []string{"schema", "apply", "--url", "ADDRESS", "--to", otherDatabase, "--auto-approve"}},
	{name: "compat schema diff", target: clirun.Compat, args: []string{"schema", "diff", "--from", "ADDRESS", "--to", otherDatabase}},
	{name: "compat schema clean", target: clirun.Compat, args: []string{"schema", "clean", "--url", "ADDRESS", "--auto-approve"}},
	{name: "compat schema plan new", target: clirun.Compat, args: []string{"schema", "plan", "new", "--from", "ADDRESS", "--to", "file://schema.sql"}},
	{name: "compat schema plan new, --to", target: clirun.Compat, args: []string{"schema", "plan", "new", "--from", "sqlite://t.db", "--to", "ADDRESS"}},
	{name: "compat schema test", target: clirun.Compat, args: []string{"schema", "test", "--dev-url", otherDatabase, "--url", "ADDRESS", "tests"}},
	{name: "compat schema stats", target: clirun.Compat, args: []string{"schema", "stats", "inspect", "--db-url", "ADDRESS"}},
}

// probeForms returns the address forms that probes names.
func probeForms(c *qt.C) []addressForm {
	c.Helper()
	forms := slices.DeleteFunc(slices.Clone(addressForms), func(form addressForm) bool { return !slices.Contains(probes, form.name) })
	c.Assert(forms, qt.HasLen, len(probes))
	return forms
}

// runWithForm runs a command with an address, holds everything it wrote to
// having no part of the password, and returns what it did.
func runWithForm(c *qt.C, dir string, target clirun.Target, args []string, form addressForm) clirun.Result {
	c.Helper()
	got := clirun.Run(c, target, clirun.Options{Dir: dir, Timeout: 30 * time.Second}, withAddress(args, form.address)...)
	assertNoPassword(c, got.Stdout)
	assertNoPassword(c, got.Stderr)
	assertNoPasswordInFiles(c, dir)
	return got
}

// reachedTheAddress reports whether a run failed on the address under test: it
// names the port nothing listens on, in the refused connection or in the address
// it shows without the password. A run that stopped earlier, at a flag or at
// another input, does not.
func reachedTheAddress(got clirun.Result) bool {
	output := got.Stdout + got.Stderr
	return got.ExitCode != 0 && (strings.Contains(output, refused) || strings.Contains(output, "port=1 password=redacted"))
}

// Whichever form holds the password, no part of it reaches the standard output,
// the standard error or a file the run wrote.
func TestEveryFormHidesThePasswordE2E(t *testing.T) {
	dir := newWorkspace(qt.New(t))
	for _, form := range addressForms {
		t.Run(form.name, func(t *testing.T) {
			c := qt.New(t)

			got := runWithForm(c, dir, clirun.Ptah, []string{"db", "read", "--db-url", "ADDRESS"}, form)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0)
		})
	}
}

// Whichever verb reads an address, it passes its errors through the code that
// masks them. A command that stops before it opens the address proves nothing
// here, so each one has to fail on the address with at least one of the probes.
// Each verb has a directory of its own, so the verbs run side by side.
func TestNoVerbPrintsAPasswordE2E(t *testing.T) {
	forms := probeForms(qt.New(t))
	for _, verb := range verbs {
		t.Run(verb.name, func(t *testing.T) {
			t.Parallel()
			c := qt.New(t)
			dir := newWorkspace(c)
			answers := make([]string, 0, len(forms))
			reached := make([]bool, 0, len(forms))
			for _, form := range forms {
				got := runWithForm(c, dir, verb.target, verb.args, form)
				answers = append(answers, form.name+": "+got.Stderr)
				reached = append(reached, reachedTheAddress(got))
			}
			c.Assert(reached, qt.Contains, true, qt.Commentf("no form reached the address:\n%s", strings.Join(answers, "\n")))
		})
	}
}

// ptah mcp ends with its input and connects to nothing by itself. It still writes
// what it was started with to its audit record. TestMCPPrintsNoPasswordE2E makes
// it connect.
func TestMCPWithoutACallPrintsNoPasswordE2E(t *testing.T) {
	c := qt.New(t)
	dir := newWorkspace(c)
	for _, form := range probeForms(c) {
		t.Run(form.name, func(t *testing.T) {
			runWithForm(qt.New(t), dir, clirun.Ptah, mcpArgs, form)
		})
	}
}

// A refusal still says what is wrong with the address, and the address it names
// stays readable: an error that said nothing would pass every absence check above.
func TestARefusalSaysWhatIsWrongE2E(t *testing.T) {
	tests := []struct {
		name    string
		target  clirun.Target
		args    []string
		address string
		want    string
	}{
		{
			name:    "a reserved character in a URL's password",
			target:  clirun.Ptah,
			args:    []string{"db", "capabilities", "--db-url", "ADDRESS"},
			address: "postgres://app:" + password + "@" + refused + "/shop",
			want:    `invalid database URL: parse "postgres://app:***@127.0.0.1:1/shop": the user name or password cannot be read as written; percent-encode the characters a URL reserves, such as @ : / ? # and %`,
		},
		{
			name:    "a reserved character in a MySQL URL's password",
			target:  clirun.Ptah,
			args:    []string{"db", "capabilities", "--db-url", "ADDRESS"},
			address: "mysql://app:" + password + "@" + refused + "/shop",
			want:    `invalid database URL: invalid mysql URL: the user name or password cannot be read as written; percent-encode`,
		},
		{
			name:    "a DSN with no scheme and a user net/url refuses as a scheme",
			target:  clirun.Ptah,
			args:    []string{"db", "capabilities", "--db-url", "ADDRESS"},
			address: "my_app:" + password + "@tcp(" + refused + ")/shop",
			want:    `invalid database URL: parse "my_app:***@tcp(127.0.0.1:1)/shop": first path segment in URL cannot contain colon`,
		},
		{
			name:    "a DSN with no scheme",
			target:  clirun.Ptah,
			args:    []string{"db", "capabilities", "--db-url", "ADDRESS"},
			address: "app:" + password + "@tcp(" + refused + ")/shop",
			want:    `invalid database URL: parse "app:***@tcp(127.0.0.1:1)/shop": the user name or password cannot be read as written`,
		},
		{
			name:    "a port that is not a number, behind a password",
			target:  clirun.Ptah,
			args:    []string{"db", "capabilities", "--db-url", "ADDRESS"},
			address: "postgres://app:" + password + "@127.0.0.1:54x2/shop",
			want:    `invalid port ":54x2" after host`,
		},
		{
			name:    "a host net/url refuses, behind a password",
			target:  clirun.Ptah,
			args:    []string{"db", "capabilities", "--db-url", "ADDRESS"},
			address: "postgres://app:" + password + "@bad^host/shop",
			want:    `invalid character "^" in host name`,
		},
		{
			name:    "a MySQL DSN with no database",
			target:  clirun.Ptah,
			args:    []string{"db", "capabilities", "--db-url", "ADDRESS"},
			address: "mysql://app:" + password + "@tcp(" + refused + ")",
			want:    `invalid mysql URL: invalid DSN: missing the slash separating the database name`,
		},
		{
			name:    "a parameter the driver refuses, behind a password",
			target:  clirun.Ptah,
			args:    []string{"db", "capabilities", "--db-url", "ADDRESS"},
			address: "mysql://app:" + password + "@tcp(" + refused + ")/shop?parseTime=maybe",
			want:    `invalid mysql URL: invalid bool value: maybe`,
		},
		{
			name:    "a server that does not answer, behind a password",
			target:  clirun.Ptah,
			args:    []string{"db", "capabilities", "--db-url", "ADDRESS"},
			address: "mysql://app:" + password + "@tcp(" + refused + ")/shop",
			want:    `dial tcp 127.0.0.1:1`,
		},
		{
			name:    "a dev URL of a dialect nothing serves",
			target:  clirun.Ptah,
			args:    []string{"migrations", "lint", "--dev-url", "ADDRESS", "--migrations-dir", "migrations", "--latest", "1"},
			address: "db2://app:" + password + "@" + refused + "/dev",
			want:    `db2://app:***@127.0.0.1:1/dev`,
		},
		{
			name:    "a source of a kind the flag does not take",
			target:  clirun.Compat,
			args:    []string{"schema", "plan", "new", "--from", "ADDRESS", "--to", "file://schema.sql"},
			address: "db2://app:" + password + "@" + refused + "/shop",
			want:    `--from "db2://app:***@127.0.0.1:1/shop": unsupported desired-state URL scheme "db2"`,
		},
		// #nosec G101 -- fixture URL with a made-up password, not a credential
		{
			name:    "a reserved character on the compatibility surface",
			target:  clirun.Compat,
			args:    []string{"schema", "inspect", "--url", "ADDRESS"},
			address: "postgres://app:" + password + "@" + refused + "/shop",
			want:    `parse "postgres://app:***@127.0.0.1:1/shop": the user name or password cannot be read as written`,
		},
	}

	dir := newWorkspace(qt.New(t))
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := clirun.Run(c, test.target, clirun.Options{Dir: dir, Timeout: 30 * time.Second}, withAddress(test.args, test.address)...)

			c.Assert(got.ExitCode, qt.Not(qt.Equals), 0)
			c.Assert(got.Stderr, qt.Contains, test.want)
			assertNoPassword(c, got.Stdout)
			assertNoPassword(c, got.Stderr)
		})
	}
}

// What a run prints about the address it was given keeps the address, with only
// the password gone, in every form that has one. An address with no password
// comes through as it was written.
func TestTheDisplayKeepsTheAddressE2E(t *testing.T) {
	tests := []struct {
		name    string
		address string
		want    string
	}{
		// #nosec G101 -- fixture URL with a made-up password, not a credential
		{name: "a URL", address: "postgres://app:" + url.QueryEscape(password) + "@" + refused + "/shop", want: "postgres://app:***@127.0.0.1:1/shop"},
		{name: "a URL with no password", address: "postgres://app@" + refused + "/shop", want: "postgres://app@127.0.0.1:1/shop"},
		{name: "a URL with no user", address: "postgres://" + refused + "/shop", want: "postgres://127.0.0.1:1/shop"},
		{name: "a DSN with a scheme", address: "mysql://app:" + password + "@tcp(" + refused + ")/shop", want: "mysql://app:***@tcp(127.0.0.1:1)/shop"},
		{name: "a DSN with no scheme", address: "app:" + password + "@tcp(" + refused + ")/shop", want: "app:***@tcp(127.0.0.1:1)/shop"},
		{name: "a DSN with no password", address: "mysql://app@tcp(" + refused + ")/shop", want: "mysql://app@tcp(127.0.0.1:1)/shop"},
		{name: "a socket", address: "mysql://app:" + password + "@unix(/tmp/absent.sock)/shop", want: "mysql://app:***@unix(/tmp/absent.sock)/shop"},
		{name: "keywords", address: "host=127.0.0.1 port=1 password='" + password + "' dbname=shop", want: "host=127.0.0.1 port=1 password=redacted dbname=shop"},
		{name: "a secret parameter", address: "postgres://" + refused + "/shop?sslpassword=" + url.QueryEscape(password) + "&sslmode=disable", want: "postgres://127.0.0.1:1/shop?sslmode=disable&sslpassword=redacted"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: 30 * time.Second}, "db", "read", "--db-url", test.address)

			c.Assert(got.Stdout+got.Stderr, qt.Contains, "Reading schema from database: "+test.want)
			assertNoPassword(c, got.Stdout)
			assertNoPassword(c, got.Stderr)
		})
	}
}

// project inspect reads an address out of a file and reports it, with no flag or
// connection in between.
func TestProjectInspectPrintsNoPasswordE2E(t *testing.T) {
	for _, format := range []string{"text", "json"} {
		t.Run(format, func(t *testing.T) {
			c := qt.New(t)
			dir := newWorkspace(c)
			address := "mysql://app:" + password + "@tcp(db.internal:3306)/shop"
			writeProjectFile(c, dir, address)

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir}, "project", "inspect", "--env", "local", "--format", format)

			c.Assert(got.ExitCode, qt.Equals, 0, qt.Commentf("%s", got.Stderr))
			c.Assert(got.Stdout, qt.Contains, "mysql://app:***@tcp(db.internal:3306)/shop")
			assertNoPassword(c, got.Stdout)
			assertNoPassword(c, got.Stderr)
		})
	}
}

// providerOnlyEngine is the official engine whose URL scheme the address
// carries when no built-in engine of this binary serves it, so only the
// engine's provider can. The two MCP tests below split the address forms by it:
// `ptah mcp` starts for an engine it serves by itself and refuses one only a
// provider serves, so an engine that moves to its provider moves from one test
// to the other with no edit here.
func providerOnlyEngine(address string) (providercatalog.Entry, bool) {
	scheme, _, isURL := strings.Cut(address, "://")
	entry, providerOnly := providercatalog.ProviderOnly(scheme)
	return entry, isURL && providerOnly
}

// formsTheServerStartsWith are the address forms of an engine this binary serves
// by itself.
func formsTheServerStartsWith() []addressForm {
	return slices.DeleteFunc(slices.Clone(addressForms), func(form addressForm) bool {
		_, providerOnly := providerOnlyEngine(form.address)
		return providerOnly
	})
}

// formsOnlyAProviderServes are the address forms of an engine only its provider
// serves.
func formsOnlyAProviderServes() []addressForm {
	return slices.DeleteFunc(slices.Clone(addressForms), func(form addressForm) bool {
		_, providerOnly := providerOnlyEngine(form.address)
		return !providerOnly
	})
}

// noProviderInstalled is the environment with the user store in an empty
// directory, so no provider a developer installed serves the run, and with no
// PTAH_* variable configuring the command beside its flags. A later entry wins
// over the inherited one of the same name.
func noProviderInstalled(c *qt.C) []string {
	c.Helper()
	home := c.TempDir()
	return append(clirun.WithoutPtahVariables(os.Environ()),
		"HOME="+home, "XDG_CACHE_HOME="+home, "LocalAppData="+home)
}

// With no provider installed, `ptah mcp` refuses an address of an engine only a
// provider serves before it opens the transport: it exits 2, writes nothing a
// client would read, and names the command that installs the provider, without
// any part of the password. The verb table holds the same run to the absence of
// the password alone, which a refusal that said nothing would also pass.
func TestMCPRefusesAnEngineWithNoProviderE2E(t *testing.T) {
	c := qt.New(t)
	forms := formsOnlyAProviderServes()
	c.Assert(forms, qt.Not(qt.HasLen), 0)
	for _, form := range forms {
		t.Run(form.name, func(t *testing.T) {
			c := qt.New(t)
			dir := newWorkspace(c)
			engine, _ := providerOnlyEngine(form.address)

			got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir, Env: noProviderInstalled(c), Timeout: 30 * time.Second},
				withAddress(mcpArgs, form.address)...)

			c.Assert(got.ExitCode, qt.Equals, 2, qt.Commentf("%s", got.Stderr))
			c.Assert(got.Stdout, qt.Equals, "")
			c.Assert(got.Stderr, qt.Contains, "Run `ptah providers install "+engine.EngineID+"`")
			assertNoPassword(c, got.Stderr)
			assertNoPasswordInFiles(c, dir)
		})
	}
}

// ptah mcp hands what a database refused to a model, which is the one reader that
// must not see an address at all, and it writes an audit record too.
func TestMCPPrintsNoPasswordE2E(t *testing.T) {
	binary := clirun.Build(qt.New(t), clirun.Ptah)
	for _, form := range formsTheServerStartsWith() {
		t.Run(form.name, func(t *testing.T) {
			c := qt.New(t)
			dir := newWorkspace(c)
			// #nosec G204 -- the test runs the ptah binary clirun built from this checkout
			cmd := exec.Command(binary, withAddress(mcpArgs, form.address)...)
			cmd.Dir = dir
			// An exported PTAH_* variable would configure the server beside the flags.
			cmd.Env = clirun.WithoutPtahVariables(os.Environ())
			client := mcp.NewClient(&mcp.Implementation{Name: "passworddisplay-e2e", Version: "1"}, nil)
			session, err := client.Connect(c.Context(), &mcp.CommandTransport{Command: cmd}, nil)
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() { c.Check(session.Close(), qt.IsNil) })

			for _, call := range []struct {
				name      string
				arguments map[string]any
			}{
				{name: "describe_session", arguments: make(map[string]any)},
				{name: "read_database", arguments: make(map[string]any)},
				{name: "inference_status", arguments: map[string]any{"run_id": "r1"}},
			} {
				result, callErr := session.CallTool(c.Context(), &mcp.CallToolParams{Name: call.name, Arguments: call.arguments})
				c.Assert(callErr, qt.IsNil, qt.Commentf("%s", call.name))
				encoded, marshalErr := json.Marshal(result)
				c.Assert(marshalErr, qt.IsNil)
				assertNoPassword(c, string(encoded))
			}
			assertNoPasswordInFiles(c, dir)
		})
	}
}
